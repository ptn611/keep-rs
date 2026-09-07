//! Absorb-order keeper discovery (AUDIT_PLAN_ABSORB_ORDER.md §4).
//!
//! Absorb makers are queue orders, so DLOB never contains them. When the filler
//! sees a triggered-origin taker it scans subscribed users for eligible absorb
//! makers instead of relying on DLOB crosses. Contract gates
//! (`is_maker_for_taker`, `fulfill_*_with_match`) remain the backstop.

use std::collections::BTreeSet;

use drift_rs::{
    OffsetType, OrderExt, Pubkey,
    account_map::AccountMap,
    types::{
        MarketId, MarketType, Order, OrderStatus, OrderTriggerCondition, OrderType,
        PositionDirection,
    },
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

/// Scan subscribed users for absorb-maker candidates for a triggered taker.
///
/// Returns up to `limit` `(maker_pubkey, order_id)` pairs, sorted for
/// determinism, deduplicated. Stale entries (beyond staleness bound, except
/// initial-sync slot 0) are skipped. Contract gates still decide the fill.
pub fn find_absorb_makers(
    account_map: &AccountMap,
    market: MarketId,
    taker_side: PositionDirection,
    current_slot: u64,
    limit: usize,
) -> Vec<(Pubkey, u32)> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    account_map.iter_accounts_with::<drift_rs::types::accounts::User>(|pubkey, user, slot| {
        if out.len() >= limit {
            return;
        }
        if !slot_fresh_enough(slot, current_slot) {
            return;
        }
        for order in user.orders.iter() {
            if out.len() >= limit {
                break;
            }
            if !is_absorb_maker_order(order, market, taker_side) {
                continue;
            }
            if seen.insert((*pubkey, order.order_id)) {
                out.push((*pubkey, order.order_id));
            }
        }
    });
    out.sort();
    out.truncate(limit);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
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
