//! Absorb-order keeper discovery (AUDIT_PLAN_ABSORB_ORDER.md §4).
//!
//! Absorb makers are queue orders, so DLOB never contains them. When the filler
//! sees a triggered-origin taker it scans subscribed users for eligible absorb
//! makers instead of relying on DLOB crosses. Contract gates
//! (`is_maker_for_taker`, `fulfill_*_with_match`) remain the backstop.

use std::collections::BTreeSet;

use drift_rs::{
    OffsetType, OrderExt, Pubkey, Wallet,
    account_map::AccountMap,
    types::{MarketId, Order, OrderStatus, OrderTriggerCondition, OrderType, PositionDirection},
};

/// Must match contract `OrderBitFlag::AbsorbTriggeredOnly` (state/user.rs).
pub const ABSORB_TRIGGERED_ONLY_FLAG: u8 = 0b01000000;
/// Max absorb makers attached per fill (CU bound, well under on-chain 16).
pub const MAX_ABSORB_MAKERS_PER_FILL: usize = 4;
/// Max slot lag for scanned maker data. Slot 0 marks initial-sync baseline
/// (`sync_user_accounts`) and is always accepted.
pub const ABSORB_MAKER_MAX_STALENESS_SLOTS: u64 = 150;

/// Mirror of contract `is_triggered_origin_taker`: a fired trigger order that
/// is itself allowed to take (not post-only). Corrupt/undecodable fields fail
/// closed to false (skip, no revert).
pub fn is_triggered_origin_order(order: &Order) -> bool {
    if order.post_only() == Some(true) {
        return false;
    }
    let is_trigger_kind = matches!(
        order.order_type(),
        Some(OrderType::TriggerMarket) | Some(OrderType::TriggerLimit)
    );
    let fired = matches!(
        order.trigger_condition(),
        Some(OrderTriggerCondition::TriggeredAbove) | Some(OrderTriggerCondition::TriggeredBelow)
    );
    is_trigger_kind && fired
}

/// Pure predicate: is this an eligible absorb maker for `market` against a taker
/// of side `taker_side`? Maker must be open Limit + Queue with the absorb bit,
/// on the same market and the opposite side.
pub fn is_absorb_maker_order(
    order: &Order,
    market: MarketId,
    taker_side: PositionDirection,
) -> bool {
    if order.status() != Some(OrderStatus::Open) {
        return false;
    }
    if order.order_type() != Some(OrderType::Limit) {
        return false;
    }
    if order.offset_type() != Some(OffsetType::Queue) {
        return false;
    }
    if order.bit_flags() & ABSORB_TRIGGERED_ONLY_FLAG == 0 {
        return false;
    }
    if order.market_index != market.index() {
        return false;
    }
    if order.market_type() != Some(market.kind()) {
        return false;
    }
    let maker_side = match order.direction() {
        Some(side) => side,
        None => return false,
    };
    maker_side == opposite_side(taker_side)
}

fn opposite_side(side: PositionDirection) -> PositionDirection {
    match side {
        PositionDirection::Long => PositionDirection::Short,
        PositionDirection::Short => PositionDirection::Long,
    }
}

fn slot_fresh_enough(slot: u64, current_slot: u64) -> bool {
    slot == 0 || current_slot.saturating_sub(slot) <= ABSORB_MAKER_MAX_STALENESS_SLOTS
}

/// Pure predicate: is this order a fired trigger taker with remaining quantity
/// that absorb makers could fill? (Taker side of the absorb interaction.
/// Post-only trigger orders — e.g. TriggerLimit+Queue — can never take and are
/// excluded via [`is_triggered_origin_order`].)
pub fn is_absorb_eligible_taker(order: &Order, market: MarketId) -> bool {
    if !is_triggered_origin_order(order) {
        return false;
    }
    if order.market_index != market.index() {
        return false;
    }
    if order.market_type() != Some(market.kind()) {
        return false;
    }
    if order.status() != Some(OrderStatus::Open) {
        return false;
    }
    order
        .base_asset_amount
        .saturating_sub(order.base_asset_amount_filled)
        > 0
}

/// Scan subscribed users for fired trigger takers that DLOB crosses may miss
/// (their only liquidity may be absorb makers, which never enter DLOB).
/// Returns up to `limit` `(taker_pubkey, order_id, taker_side)`, sorted.
/// See [`find_absorb_makers`] for freshness/exclusion semantics.
pub fn find_absorb_eligible_takers(
    account_map: &AccountMap,
    market: MarketId,
    current_slot: u64,
    limit: usize,
    exclude: &[(Pubkey, u32)],
) -> Vec<(Pubkey, u32, PositionDirection)> {
    let mut users: Vec<(Pubkey, drift_rs::types::accounts::User, u64)> = Vec::new();
    account_map.iter_accounts_with::<drift_rs::types::accounts::User>(|pubkey, user, slot| {
        users.push((*pubkey, user.clone(), slot));
    });
    find_absorb_eligible_takers_in(
        users.iter().map(|(k, u, s)| (*k, u, *s)),
        market,
        current_slot,
        limit,
        exclude,
    )
}

/// Pure core of [`find_absorb_eligible_takers`]: fully offline-testable.
pub fn find_absorb_eligible_takers_in<'a>(
    users: impl IntoIterator<Item = (Pubkey, &'a drift_rs::types::accounts::User, u64)>,
    market: MarketId,
    current_slot: u64,
    limit: usize,
    exclude: &[(Pubkey, u32)],
) -> Vec<(Pubkey, u32, PositionDirection)> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for (pubkey, user, slot) in users {
        if !slot_fresh_enough(slot, current_slot) {
            continue;
        }
        for order in user.orders.iter() {
            if !is_absorb_eligible_taker(order, market) {
                continue;
            }
            if exclude.contains(&(pubkey, order.order_id)) {
                continue;
            }
            let side = match order.direction() {
                Some(d) => d,
                None => continue,
            };
            if seen.insert((pubkey, order.order_id)) {
                out.push((pubkey, order.order_id, side));
            }
        }
    }
    out.sort_by(|a, b| (a.0, a.1).cmp(&(b.0, b.1)));
    out.truncate(limit);
    out
}

/// Scan subscribed users for absorb-maker candidates for a triggered taker.
///
/// Returns up to `limit` `(maker_pubkey, order_id)` pairs, sorted for
/// determinism, deduplicated. Stale entries (beyond staleness bound, except
/// initial-sync slot 0) are skipped. Makers in `exclude` (already tried) are
/// skipped so a rescan always makes progress. Contract gates decide the fill.
pub fn find_absorb_makers(
    account_map: &AccountMap,
    market: MarketId,
    taker_side: PositionDirection,
    current_slot: u64,
    limit: usize,
    exclude: &[Pubkey],
) -> Vec<(Pubkey, u32)> {
    let mut users: Vec<(Pubkey, drift_rs::types::accounts::User, u64)> = Vec::new();
    account_map.iter_accounts_with::<drift_rs::types::accounts::User>(|pubkey, user, slot| {
        users.push((*pubkey, user.clone(), slot));
    });
    find_absorb_makers_in(
        users.iter().map(|(k, u, s)| (*k, u, *s)),
        market,
        taker_side,
        current_slot,
        limit,
        exclude,
    )
}

/// Pure core of [`find_absorb_makers`] over an explicit user set: fully
/// offline-testable, no client handles required.
pub fn find_absorb_makers_in<'a>(
    users: impl IntoIterator<Item = (Pubkey, &'a drift_rs::types::accounts::User, u64)>,
    market: MarketId,
    taker_side: PositionDirection,
    current_slot: u64,
    limit: usize,
    exclude: &[Pubkey],
) -> Vec<(Pubkey, u32)> {
    // Collect ALL eligible candidates first, then sort + truncate: breaking out
    // at `limit` mid-iteration would make the selected subset depend on map
    // iteration order (nondeterministic across runs).
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for (pubkey, user, slot) in users {
        if exclude.contains(&pubkey) {
            continue;
        }
        if !slot_fresh_enough(slot, current_slot) {
            continue;
        }
        for order in user.orders.iter() {
            if !is_absorb_maker_order(order, market, taker_side) {
                continue;
            }
            if seen.insert((pubkey, order.order_id)) {
                out.push((pubkey, order.order_id));
            }
        }
    }
    out.sort();
    out.truncate(limit);
    out
}

/// Reduce finder output to unique maker subaccounts (terra ABSORB-KEEPER-02r2c).
///
/// The finder yields one entry per (maker, order): a maker with several
/// eligible queue orders appears multiple times, and the taker or filler may
/// themselves own absorb orders. Emitting any subaccount twice as a writable
/// remaining account makes Solana reject the tx with AccountLoadedTwice
/// before the contract runs — so dedupe by pubkey here, seeding the seen-set
/// with `extra_exclude` (taker + filler subaccounts). First occurrence wins;
/// finder output is already slot-freshness + pubkey sorted, so the result is
/// deterministic.
pub fn unique_maker_pubkeys(
    pairs: impl IntoIterator<Item = (Pubkey, u32)>,
    extra_exclude: &[Pubkey],
) -> Vec<Pubkey> {
    let mut seen: BTreeSet<Pubkey> = extra_exclude.iter().copied().collect();
    let mut out = Vec::new();
    for (pubkey, _order_id) in pairs {
        if seen.insert(pubkey) {
            out.push(pubkey);
        }
    }
    out
}

/// Canonicalize a maker list before `fill_perp_order` (terra ABSORB-KEEPER-02r2d).
///
/// `fill_perp_order` appends every maker's User subaccount + UserStats as
/// WRITABLE remaining accounts with no dedupe (drift-rs `lib.rs`), while base
/// accounts already carry taker/filler (+stats, +referrer when referred). Any
/// repeated writable key makes the runtime reject the whole tx with
/// AccountLoadedTwice before on-chain gates run. Drop repeats here,
/// first-wins: this covers DLOB crosses with several orders from one
/// subaccount, same-authority stats collisions across subaccounts, and the
/// top-maker fallback. A dropped duplicate could only have turned the tx into
/// a guaranteed reject, so this is a no-op for every previously-successful tx
/// and converts guaranteed-rejects into (possibly partial) fills.
/// `extra_subaccounts`/`extra_stats` seed the seen-sets (taker, filler,
/// referrer identities).
pub fn canonicalize_maker_accounts(
    makers: Vec<drift_rs::types::accounts::User>,
    extra_subaccounts: &[Pubkey],
    extra_stats: &[Pubkey],
) -> Vec<drift_rs::types::accounts::User> {
    let mut seen_sub: BTreeSet<Pubkey> = extra_subaccounts.iter().copied().collect();
    let mut seen_stats: BTreeSet<Pubkey> = extra_stats.iter().copied().collect();
    let mut out = Vec::with_capacity(makers.len());
    for m in makers {
        let sub = Wallet::derive_user_account(&m.authority, m.sub_account_id);
        let stats = Wallet::derive_stats_account(&m.authority);
        if !seen_sub.insert(sub) {
            continue;
        }
        if !seen_stats.insert(stats) {
            continue;
        }
        out.push(m);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use drift_rs::types::MarketType;
    use drift_rs::types::accounts::User;

    fn absorb_order() -> Order {
        let mut o = Order::default();
        o.market_index = 0;
        o.order_id = 7;
        o.set_status(OrderStatus::Open);
        o.set_order_type(OrderType::Limit);
        o.set_market_type(MarketType::Perp);
        o.set_direction(PositionDirection::Short);
        // Queue + absorb bit via packed flags; post_only false by default.
        o.set_offset_type(OffsetType::Queue);
        o.set_bit_flags(ABSORB_TRIGGERED_ONLY_FLAG);
        o
    }

    fn user_with(order: Order) -> User {
        let mut u = User::default();
        u.orders[0] = order;
        u
    }

    fn maker_user(authority_seed: u8, sub_account_id: u16) -> User {
        let mut u = User::default();
        u.authority = Pubkey::new_from_array([authority_seed; 32]);
        u.sub_account_id = sub_account_id;
        u
    }

    #[test]
    fn canonicalize_drops_dup_sub_stats_and_seeds() {
        let taker = maker_user(90, 0);
        let taker_sub = Wallet::derive_user_account(&taker.authority, 0);
        let taker_stats = Wallet::derive_stats_account(&taker.authority);
        // same subaccount twice + same authority other subaccount (stats collide)
        // + taker riding as maker + one clean maker
        let makers = vec![
            maker_user(1, 0),
            maker_user(1, 1),
            maker_user(1, 0),
            taker,
            maker_user(2, 0),
        ];
        let got = canonicalize_maker_accounts(makers, &[taker_sub], &[taker_stats]);
        // first-wins: (1,0) kept, (1,1) dropped on stats, dup (1,0) dropped,
        // taker dropped, (2,0) kept
        let subs: Vec<Pubkey> = got
            .iter()
            .map(|u| Wallet::derive_user_account(&u.authority, u.sub_account_id))
            .collect();
        assert_eq!(
            subs,
            vec![
                Wallet::derive_user_account(&Pubkey::new_from_array([1; 32]), 0),
                Wallet::derive_user_account(&Pubkey::new_from_array([2; 32]), 0),
            ]
        );
    }

    #[test]
    fn absorb_maker_predicate_matrix() {
        let market = MarketId::new(0, MarketType::Perp);
        // taker Long -> maker must be Short absorb
        assert!(is_absorb_maker_order(
            &absorb_order(),
            market,
            PositionDirection::Long
        ));
        // same side rejected
        assert!(!is_absorb_maker_order(
            &absorb_order(),
            market,
            PositionDirection::Short
        ));
        // wrong market rejected
        assert!(!is_absorb_maker_order(
            &absorb_order(),
            MarketId::new(1, MarketType::Perp),
            PositionDirection::Long
        ));
        // wrong market type rejected
        assert!(!is_absorb_maker_order(
            &absorb_order(),
            MarketId::new(0, MarketType::Spot),
            PositionDirection::Long
        ));
        // no absorb bit rejected
        let mut o = absorb_order();
        o.set_bit_flags(0);
        assert!(!is_absorb_maker_order(&o, market, PositionDirection::Long));
        // non-queue rejected
        let mut o = absorb_order();
        o.set_offset_type(OffsetType::Oracle);
        assert!(!is_absorb_maker_order(&o, market, PositionDirection::Long));
        // non-open rejected
        let mut o = absorb_order();
        o.set_status(OrderStatus::Init);
        assert!(!is_absorb_maker_order(&o, market, PositionDirection::Long));
        // non-limit rejected
        let mut o = absorb_order();
        o.set_order_type(OrderType::Market);
        assert!(!is_absorb_maker_order(&o, market, PositionDirection::Long));
    }

    #[test]
    fn triggered_origin_predicate() {
        // default order: not trigger kind
        assert!(!is_triggered_origin_order(&Order::default()));
        // fired trigger market, not post-only
        let mut o = Order::default();
        o.set_order_type(OrderType::TriggerMarket);
        o.set_trigger_condition(OrderTriggerCondition::TriggeredAbove);
        assert!(is_triggered_origin_order(&o));
        // untriggered trigger market rejected
        let mut o = Order::default();
        o.set_order_type(OrderType::TriggerMarket);
        o.set_trigger_condition(OrderTriggerCondition::Above);
        assert!(!is_triggered_origin_order(&o));
    }

    #[test]
    fn slot_freshness_bounds() {
        assert!(slot_fresh_enough(0, 99999)); // initial-sync baseline always accepted
        assert!(slot_fresh_enough(1000, 1000));
        assert!(slot_fresh_enough(
            1000,
            1000 + ABSORB_MAKER_MAX_STALENESS_SLOTS
        ));
        assert!(!slot_fresh_enough(
            1000,
            1001 + ABSORB_MAKER_MAX_STALENESS_SLOTS
        ));
    }

    #[test]
    fn find_absorb_makers_scans_user_orders() {
        // thin smoke: predicate over a user with one absorb + one plain order
        let mut u = user_with(absorb_order());
        let mut plain = absorb_order();
        plain.order_id = 9;
        plain.set_bit_flags(0);
        u.orders[1] = plain;
        let market = MarketId::new(0, MarketType::Perp);
        let hits: Vec<u32> = u
            .orders
            .iter()
            .filter(|o| is_absorb_maker_order(o, market, PositionDirection::Long))
            .map(|o| o.order_id)
            .collect();
        assert_eq!(hits, vec![7]);
    }
}

#[cfg(test)]
mod scan_tests {
    use super::*;
    use drift_rs::types::MarketType;
    use drift_rs::types::accounts::User;

    fn user_with_orders(orders: Vec<Order>) -> User {
        let mut u = User::default();
        for (i, o) in orders.into_iter().enumerate() {
            u.orders[i] = o;
        }
        u
    }

    fn absorb_order_ided(id: u32) -> Order {
        let mut o = Order::default();
        o.market_index = 0;
        o.order_id = id;
        o.set_status(OrderStatus::Open);
        o.set_order_type(OrderType::Limit);
        o.set_market_type(MarketType::Perp);
        o.set_direction(PositionDirection::Short);
        o.set_offset_type(OffsetType::Queue);
        o.set_bit_flags(ABSORB_TRIGGERED_ONLY_FLAG);
        o
    }

    fn key(seed: u8) -> Pubkey {
        Pubkey::new_from_array([seed; 32])
    }

    #[test]
    fn core_finds_and_sorts_deterministically() {
        let market = MarketId::new(0, MarketType::Perp);
        let u1 = user_with_orders(vec![absorb_order_ided(7)]);
        let u2 = user_with_orders(vec![absorb_order_ided(9)]);
        // insertion order reversed on purpose; output must be sorted
        let users = vec![(key(2), &u2, 100u64), (key(1), &u1, 100u64)];
        let got = find_absorb_makers_in(
            users.into_iter().map(|(k, u, s)| (k, u, s)),
            market,
            PositionDirection::Long,
            100,
            8,
            &[],
        );
        assert_eq!(got, vec![(key(1), 7), (key(2), 9)]);
    }

    #[test]
    fn core_excludes_tried_and_limits() {
        let market = MarketId::new(0, MarketType::Perp);
        let u1 = user_with_orders(vec![absorb_order_ided(7), absorb_order_ided(8)]);
        let users = vec![(key(1), &u1, 100u64)];
        // exclude one order's maker entirely
        let got = find_absorb_makers_in(
            users
                .iter()
                .map(|(k, u, s)| (*k, *u, *s))
                .collect::<Vec<_>>(),
            market,
            PositionDirection::Long,
            100,
            8,
            &[key(1)],
        );
        assert!(got.is_empty());
        // limit truncates
        let users = vec![(key(5), &u1, 100u64)];
        let got = find_absorb_makers_in(
            users.into_iter().map(|(k, u, s)| (k, u, s)),
            market,
            PositionDirection::Long,
            100,
            1,
            &[],
        );
        assert_eq!(got.len(), 1);
    }

    #[test]
    fn core_skips_stale_but_keeps_baseline() {
        let market = MarketId::new(0, MarketType::Perp);
        let fresh = user_with_orders(vec![absorb_order_ided(1)]);
        let stale = user_with_orders(vec![absorb_order_ided(2)]);
        let base = user_with_orders(vec![absorb_order_ided(3)]);
        let users = vec![
            (key(1), &fresh, 1000u64),
            (key(2), &stale, 10u64),
            (key(3), &base, 0u64),
        ];
        let got = find_absorb_makers_in(
            users.into_iter().map(|(k, u, s)| (k, u, s)),
            market,
            PositionDirection::Long,
            1000 + ABSORB_MAKER_MAX_STALENESS_SLOTS + 1,
            8,
            &[],
        );
        // fresh is now stale too (>bound); only slot-0 baseline survives
        assert_eq!(got, vec![(key(3), 3)]);
    }

    #[test]
    fn unique_maker_pubkeys_dedupes_and_excludes() {
        // one maker with two eligible orders + taker/filler riding along
        let pairs = vec![(key(2), 7), (key(1), 9), (key(2), 10), (key(9), 1)];
        let got = unique_maker_pubkeys(pairs, &[key(9), key(8)]);
        // first occurrence wins, excluded identities dropped
        assert_eq!(got, vec![key(2), key(1)]);
    }
}

#[cfg(test)]
mod taker_scan_tests {
    use super::*;
    use drift_rs::types::MarketType;
    use drift_rs::types::accounts::User;

    fn fired_trigger_taker() -> Order {
        let mut o = Order::default();
        o.market_index = 0;
        o.order_id = 21;
        o.base_asset_amount = 1_000_000;
        o.base_asset_amount_filled = 0;
        o.set_status(OrderStatus::Open);
        o.set_order_type(OrderType::TriggerMarket);
        o.set_market_type(MarketType::Perp);
        o.set_direction(PositionDirection::Long);
        o.set_trigger_condition(OrderTriggerCondition::TriggeredAbove);
        o
    }

    fn user_with_orders(orders: Vec<Order>) -> User {
        let mut u = User::default();
        for (i, o) in orders.into_iter().enumerate() {
            u.orders[i] = o;
        }
        u
    }

    fn key(seed: u8) -> Pubkey {
        Pubkey::new_from_array([seed; 32])
    }

    #[test]
    fn eligible_taker_predicate() {
        let market = MarketId::new(0, MarketType::Perp);
        assert!(is_absorb_eligible_taker(&fired_trigger_taker(), market));
        // filled up
        let mut o = fired_trigger_taker();
        o.base_asset_amount_filled = o.base_asset_amount;
        assert!(!is_absorb_eligible_taker(&o, market));
        // cancelled
        let mut o = fired_trigger_taker();
        o.set_status(OrderStatus::Canceled);
        assert!(!is_absorb_eligible_taker(&o, market));
        // unfired
        let mut o = fired_trigger_taker();
        o.set_trigger_condition(OrderTriggerCondition::Above);
        assert!(!is_absorb_eligible_taker(&o, market));
        // post-only trigger can never take
        let mut o = fired_trigger_taker();
        o.set_post_only(true);
        assert!(!is_absorb_eligible_taker(&o, market));
        // wrong market
        assert!(!is_absorb_eligible_taker(
            &fired_trigger_taker(),
            MarketId::new(1, MarketType::Perp)
        ));
    }

    #[test]
    fn taker_scan_finds_excludes_and_limits() {
        let market = MarketId::new(0, MarketType::Perp);
        let u = user_with_orders(vec![fired_trigger_taker()]);
        let users = vec![(key(9), &u, 500u64)];
        let got = find_absorb_eligible_takers_in(
            users.into_iter().map(|(k, u, s)| (k, u, s)),
            market,
            500,
            8,
            &[],
        );
        assert_eq!(got, vec![(key(9), 21, PositionDirection::Long)]);
        // excluded
        let users = vec![(key(9), &u, 500u64)];
        let got = find_absorb_eligible_takers_in(
            users.into_iter().map(|(k, u, s)| (k, u, s)),
            market,
            500,
            8,
            &[(key(9), 21)],
        );
        assert!(got.is_empty());
        // stale skipped
        let users = vec![(key(9), &u, 10u64)];
        let got = find_absorb_eligible_takers_in(
            users.into_iter().map(|(k, u, s)| (k, u, s)),
            market,
            500,
            8,
            &[],
        );
        assert!(got.is_empty());
    }
}
