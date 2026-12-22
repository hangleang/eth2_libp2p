use crate::TopicHash;
use crate::types::{EnrForkId, GossipEncoding, GossipKind, GossipTopic};
use helper_functions::misc;
use libp2p::gossipsub::{
    IdentTopic as Topic, PeerScoreParams, PeerScoreThresholds, TopicScoreParams,
};
use std::cmp::max;
use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;
use typenum::Unsigned as _;
use types::{
    config::Config as ChainConfig,
    nonstandard::Phase,
    phase0::{
        consts::{AttestationSubnetCount, TargetAggregatorsPerCommittee},
        primitives::Slot,
    },
    preset::Preset,
};

const MAX_IN_MESH_SCORE: f64 = 10.0;
const MAX_FIRST_MESSAGE_DELIVERIES_SCORE: f64 = 40.0;
const BEACON_BLOCK_WEIGHT: f64 = 0.5;
const BEACON_AGGREGATE_PROOF_WEIGHT: f64 = 0.5;
const VOLUNTARY_EXIT_WEIGHT: f64 = 0.05;
const PROPOSER_SLASHING_WEIGHT: f64 = 0.05;
const ATTESTER_SLASHING_WEIGHT: f64 = 0.05;

/// The time window (seconds) that we expect messages to be forwarded to us in the mesh.
const MESH_MESSAGE_DELIVERIES_WINDOW: u64 = 2;

// Const as this is used in the peer manager to prevent gossip from disconnecting peers.
pub const GREYLIST_THRESHOLD: f64 = -16000.0;

/// Builds the peer score thresholds.
pub fn peer_gossip_thresholds() -> PeerScoreThresholds {
    PeerScoreThresholds {
        gossip_threshold: -4000.0,
        publish_threshold: -8000.0,
        graylist_threshold: GREYLIST_THRESHOLD,
        accept_px_threshold: 100.0,
        opportunistic_graft_threshold: 5.0,
    }
}

pub struct PeerScoreSettings<P: Preset> {
    slot: Duration,
    epoch: Duration,

    max_positive_score: f64,

    decay_interval: Duration,
    decay_to_zero: f64,

    mesh_n: usize,
    target_aggregators_per_committee: u64,
    chain_config: Arc<ChainConfig>,
    phantom: PhantomData<P>,
}

impl<P: Preset> PeerScoreSettings<P> {
    pub fn new(chain_config: Arc<ChainConfig>, mesh_n: usize) -> PeerScoreSettings<P> {
        let slot = chain_config.slot_duration_ms;
        let beacon_attestation_subnet_weight = 1.0 / AttestationSubnetCount::U64 as f64;
        let max_positive_score = (MAX_IN_MESH_SCORE + MAX_FIRST_MESSAGE_DELIVERIES_SCORE)
            * (BEACON_BLOCK_WEIGHT
                + BEACON_AGGREGATE_PROOF_WEIGHT
                + beacon_attestation_subnet_weight * AttestationSubnetCount::U64 as f64
                + VOLUNTARY_EXIT_WEIGHT
                + PROPOSER_SLASHING_WEIGHT
                + ATTESTER_SLASHING_WEIGHT);

        PeerScoreSettings {
            slot,
            epoch: slot * P::SlotsPerEpoch::U32,
            max_positive_score,
            decay_interval: max(Duration::from_secs(1), slot),
            decay_to_zero: 0.01,
            mesh_n,
            target_aggregators_per_committee: TargetAggregatorsPerCommittee::U64,
            chain_config,
            phantom: PhantomData,
        }
    }

    pub fn get_peer_score_params(
        &self,
        active_validators: u64,
        thresholds: &PeerScoreThresholds,
        enr_fork_id: &EnrForkId,
        current_slot: Slot,
    ) -> PeerScoreParams {
        let mut params = PeerScoreParams {
            decay_interval: self.decay_interval,
            decay_to_zero: self.decay_to_zero,
            retain_score: self.epoch * 100,
            app_specific_weight: 1.0,
            ip_colocation_factor_threshold: 8.0, // Allow up to 8 nodes per IP
            behaviour_penalty_threshold: 6.0,
            behaviour_penalty_decay: self.score_parameter_decay(self.epoch * 10),
            slow_peer_decay: 0.1,
            slow_peer_weight: -10.0,
            slow_peer_threshold: 0.0,
            ..Default::default()
        };

        let target_value = Self::decay_convergence(
            params.behaviour_penalty_decay,
            10.0 / P::SlotsPerEpoch::U64 as f64,
        ) - params.behaviour_penalty_threshold;
        params.behaviour_penalty_weight = thresholds.gossip_threshold / target_value.powi(2);

        params.topic_score_cap = self.max_positive_score * 0.5;
        params.ip_colocation_factor_weight = -params.topic_score_cap;

        params.topics = HashMap::new();

        let get_hash = |kind: GossipKind| -> TopicHash {
            let topic: Topic =
                GossipTopic::new(kind, GossipEncoding::default(), enr_fork_id.fork_digest).into();
            topic.hash()
        };

        let is_izar = self.is_izar(current_slot);

        //first all fixed topics
        if !is_izar {
            params.topics.insert(
                get_hash(GossipKind::VoluntaryExit),
                Self::get_topic_params(
                    self,
                    VOLUNTARY_EXIT_WEIGHT,
                    4.0 / P::SlotsPerEpoch::U64 as f64,
                    self.epoch * 100,
                    None,
                ),
            );
        }
        params.topics.insert(
            get_hash(GossipKind::AttesterSlashing),
            Self::get_topic_params(
                self,
                ATTESTER_SLASHING_WEIGHT,
                1.0 / 5.0 / P::SlotsPerEpoch::U64 as f64,
                self.epoch * 100,
                None,
            ),
        );
        params.topics.insert(
            get_hash(GossipKind::ProposerSlashing),
            Self::get_topic_params(
                self,
                PROPOSER_SLASHING_WEIGHT,
                1.0 / 5.0 / P::SlotsPerEpoch::U64 as f64,
                self.epoch * 100,
                None,
            ),
        );

        //dynamic topics
        let (beacon_block_params, beacon_aggregate_proof_params, beacon_attestation_subnet_params) =
            self.get_dynamic_topic_params(active_validators, current_slot);

        params
            .topics
            .insert(get_hash(GossipKind::BeaconBlock), beacon_block_params);

        if !is_izar {
            params.topics.insert(
                get_hash(GossipKind::BeaconAggregateAndProof),
                beacon_aggregate_proof_params,
            );
        }

        for i in 0..self.attestation_subnet_count(current_slot) {
            params.topics.insert(
                get_hash(GossipKind::Attestation(i)),
                beacon_attestation_subnet_params.clone(),
            );
        }

        params
    }

    pub fn get_dynamic_topic_params(
        &self,
        active_validators: u64,
        current_slot: Slot,
    ) -> (TopicScoreParams, TopicScoreParams, TopicScoreParams) {
        let attestation_subnet_count = self.attestation_subnet_count(current_slot);

        // Only the attesting set attests in PQ.
        let attesters = if self.is_izar(current_slot) {
            active_validators.min(
                self.chain_config
                    .core_size
                    .saturating_add(self.chain_config.orbit_size),
            )
        } else {
            active_validators
        };

        let committees_per_slot = misc::committee_count_from_active_validator_count::<P>(attesters);
        let aggregators_per_slot = self.expected_aggregator_count_per_slot(active_validators);
        let multiple_bursts_per_subnet_per_epoch =
            committees_per_slot as u64 >= 2 * attestation_subnet_count / P::SlotsPerEpoch::U64;

        let beacon_block_params = Self::get_topic_params(
            self,
            BEACON_BLOCK_WEIGHT,
            1.0,
            self.epoch * 20,
            Some((P::SlotsPerEpoch::U64 * 5, 3.0, self.epoch, current_slot)),
        );

        let beacon_aggregate_proof_params = Self::get_topic_params(
            self,
            BEACON_AGGREGATE_PROOF_WEIGHT,
            aggregators_per_slot,
            self.epoch,
            Some((P::SlotsPerEpoch::U64 * 2, 4.0, self.epoch, current_slot)),
        );
        let beacon_attestation_subnet_params = Self::get_topic_params(
            self,
            1.0 / attestation_subnet_count as f64,
            attesters as f64 / attestation_subnet_count as f64 / P::SlotsPerEpoch::U64 as f64,
            self.epoch
                * (if multiple_bursts_per_subnet_per_epoch {
                    1
                } else {
                    4
                }),
            Some((
                P::SlotsPerEpoch::U64
                    * (if multiple_bursts_per_subnet_per_epoch {
                        4
                    } else {
                        16
                    }),
                16.0,
                if multiple_bursts_per_subnet_per_epoch {
                    self.slot * (P::SlotsPerEpoch::U64 as u32 / 2 + 1)
                } else {
                    self.epoch * 3
                },
                current_slot,
            )),
        );

        (
            beacon_block_params,
            beacon_aggregate_proof_params,
            beacon_attestation_subnet_params,
        )
    }

    pub fn attestation_subnet_count(&self, slot: Slot) -> u64 {
        self.chain_config
            .attestation_subnet_count_at(self.chain_config.phase_at_slot::<P>(slot))
            .get()
    }

    fn is_izar(&self, slot: Slot) -> bool {
        self.chain_config.phase_at_slot::<P>(slot) >= Phase::Izar
    }

    fn score_parameter_decay_with_base(
        decay_time: Duration,
        decay_interval: Duration,
        decay_to_zero: f64,
    ) -> f64 {
        let ticks = decay_time.as_secs_f64() / decay_interval.as_secs_f64();
        decay_to_zero.powf(1.0 / ticks)
    }

    fn decay_convergence(decay: f64, rate: f64) -> f64 {
        rate / (1.0 - decay)
    }

    fn threshold(decay: f64, rate: f64) -> f64 {
        Self::decay_convergence(decay, rate) * decay
    }

    fn expected_aggregator_count_per_slot(&self, active_validators: u64) -> f64 {
        let committees_per_slot =
            misc::committee_count_from_active_validator_count::<P>(active_validators);

        let committees = committees_per_slot * P::SlotsPerEpoch::U64;

        let smaller_committee_size = active_validators / committees;
        let num_larger_committees = active_validators - smaller_committee_size * committees;

        let modulo_smaller = max(
            1,
            smaller_committee_size / self.target_aggregators_per_committee,
        );
        let modulo_larger = max(
            1,
            (smaller_committee_size + 1) / self.target_aggregators_per_committee,
        );

        (((committees - num_larger_committees) * smaller_committee_size) as f64
            / modulo_smaller as f64
            + (num_larger_committees * (smaller_committee_size + 1)) as f64 / modulo_larger as f64)
            / P::SlotsPerEpoch::U64 as f64
    }

    fn score_parameter_decay(&self, decay_time: Duration) -> f64 {
        Self::score_parameter_decay_with_base(decay_time, self.decay_interval, self.decay_to_zero)
    }

    fn get_topic_params(
        &self,
        topic_weight: f64,
        expected_message_rate: f64,
        first_message_decay_time: Duration,
        // decay slots (decay time in slots), cap factor, activation window, current slot
        mesh_message_info: Option<(u64, f64, Duration, Slot)>,
    ) -> TopicScoreParams {
        let mut t_params = TopicScoreParams::default();

        t_params.topic_weight = topic_weight;

        t_params.time_in_mesh_quantum = self.slot;
        t_params.time_in_mesh_cap = 3600.0 / t_params.time_in_mesh_quantum.as_secs_f64();
        t_params.time_in_mesh_weight = 10.0 / t_params.time_in_mesh_cap;

        t_params.first_message_deliveries_decay =
            self.score_parameter_decay(first_message_decay_time);
        t_params.first_message_deliveries_cap = Self::decay_convergence(
            t_params.first_message_deliveries_decay,
            2.0 * expected_message_rate / self.mesh_n as f64,
        );
        t_params.first_message_deliveries_weight = 40.0 / t_params.first_message_deliveries_cap;

        if let Some((decay_slots, cap_factor, activation_window, current_slot)) = mesh_message_info
        {
            let decay_time = self.slot * decay_slots as u32;
            t_params.mesh_message_deliveries_decay = self.score_parameter_decay(decay_time);
            t_params.mesh_message_deliveries_threshold = Self::threshold(
                t_params.mesh_message_deliveries_decay,
                expected_message_rate / 50.0,
            );
            t_params.mesh_message_deliveries_cap =
                if cap_factor * t_params.mesh_message_deliveries_threshold < 2.0 {
                    2.0
                } else {
                    cap_factor * t_params.mesh_message_deliveries_threshold
                };
            t_params.mesh_message_deliveries_activation = activation_window;
            t_params.mesh_message_deliveries_window =
                Duration::from_secs(MESH_MESSAGE_DELIVERIES_WINDOW);
            t_params.mesh_failure_penalty_decay = t_params.mesh_message_deliveries_decay;
            t_params.mesh_message_deliveries_weight = -t_params.topic_weight;
            t_params.mesh_failure_penalty_weight = t_params.mesh_message_deliveries_weight;
            if decay_slots >= current_slot {
                t_params.mesh_message_deliveries_threshold = 0.0;
                t_params.mesh_message_deliveries_weight = 0.0;
            }
        } else {
            t_params.mesh_message_deliveries_weight = 0.0;
            t_params.mesh_message_deliveries_threshold = 0.0;
            t_params.mesh_message_deliveries_decay = 0.0;
            t_params.mesh_message_deliveries_cap = 0.0;
            t_params.mesh_message_deliveries_window = Duration::from_secs(0);
            t_params.mesh_message_deliveries_activation = Duration::from_secs(0);
            t_params.mesh_failure_penalty_decay = 0.0;
            t_params.mesh_failure_penalty_weight = 0.0;
        }

        t_params.invalid_message_deliveries_weight =
            -self.max_positive_score / t_params.topic_weight;
        t_params.invalid_message_deliveries_decay = self.score_parameter_decay(self.epoch * 50);

        t_params
    }
}

#[cfg(test)]
mod tests {
    use types::{phase0::primitives::H32, preset::Minimal};

    use super::*;

    fn scored_topics(chain_config: ChainConfig) -> (u64, Vec<GossipKind>) {
        let settings = PeerScoreSettings::<Minimal>::new(Arc::new(chain_config), 8);
        let enr_fork_id = EnrForkId {
            fork_digest: H32::zero(),
            next_fork_version: H32::zero(),
            next_fork_epoch: 0,
        };
        let params =
            settings.get_peer_score_params(1024, &peer_gossip_thresholds(), &enr_fork_id, 0);

        let scored = [
            GossipKind::BeaconAggregateAndProof,
            GossipKind::VoluntaryExit,
            GossipKind::Attestation(0),
            GossipKind::Attestation(1),
        ]
        .into_iter()
        .filter(|kind| {
            let topic: Topic = GossipTopic::new(
                kind.clone(),
                GossipEncoding::default(),
                enr_fork_id.fork_digest,
            )
            .into();
            params.topics.contains_key(&topic.hash())
        })
        .collect();

        (settings.attestation_subnet_count(0), scored)
    }

    #[test]
    fn pq_scores_one_attestation_subnet_and_no_removed_topics() {
        let (subnets, scored) =
            scored_topics(ChainConfig::minimal().start_and_stay_in(Phase::Gloas));

        assert_eq!(subnets, 64);
        assert_eq!(scored.len(), 4);

        let (subnets, scored) =
            scored_topics(ChainConfig::minimal().start_and_stay_in(Phase::Izar));

        assert_eq!(subnets, 1);
        assert_eq!(scored, [GossipKind::Attestation(0)]);
    }
}
