use std::collections::HashMap;

use crate::config::Committee;
use crate::core::SeqNumber;
use crate::messages::RandomCoin;
use crypto::PublicKey;

pub type LeaderElector = RandomLeaderElector;

pub struct RandomLeaderElector {
    committee: Committee,
    random_coins: HashMap<(SeqNumber, SeqNumber), RandomCoin>,
    fixed_leader: bool,
}

impl RandomLeaderElector {
    pub fn new(committee: Committee) -> Self {
        Self {
            committee,
            random_coins: HashMap::new(),
            fixed_leader: false,
        }
    }

    pub fn with_fixed_leader(mut self, fixed_leader: bool) -> Self {
        self.fixed_leader = fixed_leader;
        self
    }

    pub fn is_fixed_leader(&self) -> bool {
        self.fixed_leader
    }

    pub fn get_leader(&self, height: SeqNumber) -> PublicKey {
        let mut keys: Vec<_> = self.committee.authorities.keys().cloned().collect();
        keys.sort();
        if self.fixed_leader {
            return keys[0];
        }
        keys[height as usize % self.committee.size()]
    }

    pub fn add_random_coin(&mut self, random_coin: RandomCoin) {
        self.random_coins
            .insert((random_coin.height, random_coin.round), random_coin);
    }

    pub fn get_coin_leader(&self, height: SeqNumber, round: SeqNumber) -> Option<PublicKey> {
        if !self.random_coins.contains_key(&(height, round)) {
            return None;
        }
        Some(self.random_coins.get(&(height, round)).unwrap().leader)
    }
}
