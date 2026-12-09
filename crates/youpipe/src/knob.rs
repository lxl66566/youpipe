//! Parse grammar of the `YOUPIPE_*` runtime knobs.
//!
//! One rule for every knob: unset or empty reads as the caller's default; a
//! value outside the knob's accepted forms panics at first use, naming the
//! variable and the forms. Silent fallbacks hide operator typos — an early A/B
//! passed `YOUPIPE_NT_STORE=off` and silently armed NT stores on both sides —
//! and per-knob ad hoc grammars disagreed on empty values (panicking on some
//! knobs, meaning "level 1" on another).
//!
//! The parsed values stay `OnceLock`-cached at their call sites: the knobs are
//! process-global and read once per process.

/// Raw knob text; unset and empty both read as unset.
pub(crate) fn raw(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

#[cold]
#[inline(never)]
fn invalid(name: &str, value: &str, forms: &str) -> ! {
    panic!("{name}: invalid value {value:?} (leave unset/empty for the default, or use {forms})")
}

/// A knob whose accepted values are a fixed set of spellings.
pub(crate) fn spell_knob<T: Copy>(name: &str, default: T, values: &[(&str, T)], forms: &str) -> T {
    match raw(name) {
        None => default,
        Some(v) => values
            .iter()
            .find_map(|(spelling, value)| (*spelling == v).then_some(*value))
            .unwrap_or_else(|| invalid(name, &v, forms)),
    }
}

const BOOL_FORMS: &str = "\"0\"/\"1\"";

/// Boolean knob (`"0"` = off, `"1"` = on).
pub(crate) fn bool_knob(name: &str, default: bool) -> bool {
    spell_knob(name, default, &[("0", false), ("1", true)], BOOL_FORMS)
}

/// Boolean knob with a "no pin" state: `None` = unset (the knob's config tier
/// applies), `Some(v)` = explicitly pinned, shadowing that tier.
pub(crate) fn opt_bool_knob(name: &str) -> Option<bool> {
    spell_knob(
        name,
        None,
        &[("0", Some(false)), ("1", Some(true))],
        BOOL_FORMS,
    )
}

/// Batch-cap knob: `"0"` = off, `"1"` = the standard batch cap, a decimal in
/// `2..=4096` = that cap. `default_cap` applies to unset/empty (`0` for a
/// default-off knob, [`DEFAULT_CAP`] for a default-on one).
pub(crate) fn cap_knob(name: &str, default_cap: usize) -> usize {
    match raw(name) {
        None => default_cap,
        Some(v) if v == "0" => 0,
        Some(v) if v == "1" => DEFAULT_CAP,
        Some(v) => match v.parse::<usize>() {
            Ok(n) if (2..=MAX_CAP).contains(&n) => n,
            _ => invalid(name, &v, "\"0\"/\"1\"/a cap in 2..=4096"),
        },
    }
}

/// The `"1"` reading of a batch-cap knob: comfortably above the observed
/// terminal burst sizes (p50 burst ~3, ordered ~24) while keeping the scratch
/// buffer in one or two cache pages.
pub(crate) const DEFAULT_CAP: usize = 64;

/// Upper bound of a batch cap: it sizes both one claim and the per-consumer
/// scratch buffer.
const MAX_CAP: usize = 4096;

/// Numeric tier of a knob that is off / on at its built-in tier / on at an
/// explicit value (`"0"` / `"1"` / a decimal `>= 2`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Tier {
    /// `"0"`: the knob's off position.
    Off,
    /// `"1"`: the knob's built-in tier. `"1"` never reads as the number one
    /// (it would silently turn a boolean into a one-slot tier).
    On,
    /// A decimal `>= 2`: that explicit value.
    Explicit(usize),
}

/// Parse a [`Tier`] from already-read text (`None` and empty both read as
/// unset).
pub(crate) fn tier_of(name: &str, raw: Option<&str>) -> Option<Tier> {
    match raw {
        None | Some("") => None,
        Some("0") => Some(Tier::Off),
        Some("1") => Some(Tier::On),
        Some(v) => match v.parse::<usize>() {
            Ok(n) if n >= 2 => Some(Tier::Explicit(n)),
            _ => invalid(name, v, "\"0\"/\"1\"/a decimal >= 2"),
        },
    }
}

/// Tier knob with a "no pin" state: `None` = unset (the knob's config tier
/// applies), `Some(tier)` = explicitly pinned.
pub(crate) fn tier_knob(name: &str) -> Option<Tier> {
    tier_of(name, raw(name).as_deref())
}

/// Decimal knob with a "no pin" state: `None` = unset/empty (the caller
/// substitutes its default), `Some(n)` = that value (`0` included).
pub(crate) fn opt_usize_knob(name: &str) -> Option<usize> {
    match raw(name) {
        None => None,
        Some(v) => match v.parse::<usize>() {
            Ok(n) => Some(n),
            Err(_) => invalid(name, &v, "a decimal"),
        },
    }
}

/// Round/window knob in `u32` units: unset/empty = `default`, a decimal = that
/// value.
pub(crate) fn u32_knob(name: &str, default: u32) -> u32 {
    match raw(name) {
        None => default,
        Some(v) => match v.parse::<u32>() {
            Ok(n) => n,
            Err(_) => invalid(name, &v, "a decimal"),
        },
    }
}

/// Whether the knob is set to any accepted-or-not value (empty reads as
/// unset). For knobs whose presence, not value, carries the meaning.
pub(crate) fn is_set(name: &str) -> bool {
    raw(name).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Temp knob variable: sets the value for the test's scope and removes it
    /// on drop, so a failing assertion cannot leak the value into another
    /// test. Test-only names keep the process-global env off the real knobs
    /// other tests' pipelines read concurrently.
    struct TempKnob(&'static str);

    impl TempKnob {
        fn set(name: &'static str, value: &str) -> Self {
            // SAFETY: test-only variable names, unique per test.
            unsafe { std::env::set_var(name, value) };
            Self(name)
        }

        fn unset(name: &'static str) -> Self {
            unsafe { std::env::remove_var(name) };
            Self(name)
        }
    }

    impl Drop for TempKnob {
        fn drop(&mut self) {
            // SAFETY: the variable was set by this test only.
            unsafe { std::env::remove_var(self.0) };
        }
    }

    #[test]
    fn bool_knob_grammar() {
        let _unset = TempKnob::unset("YOUPIPE_TEST_BOOL");
        assert!(bool_knob("YOUPIPE_TEST_BOOL", true));
        assert!(!bool_knob("YOUPIPE_TEST_BOOL", false));

        let _empty = TempKnob::set("YOUPIPE_TEST_BOOL", "");
        assert!(bool_knob("YOUPIPE_TEST_BOOL", true));

        let _off = TempKnob::set("YOUPIPE_TEST_BOOL", "0");
        assert!(!bool_knob("YOUPIPE_TEST_BOOL", true));

        let _on = TempKnob::set("YOUPIPE_TEST_BOOL", "1");
        assert!(bool_knob("YOUPIPE_TEST_BOOL", false));
    }

    #[test]
    #[should_panic(expected = "YOUPIPE_TEST_BOOL: invalid value \"true\"")]
    fn bool_knob_malformed_panics_with_forms() {
        let _on = TempKnob::set("YOUPIPE_TEST_BOOL", "true");
        bool_knob("YOUPIPE_TEST_BOOL", false);
    }

    #[test]
    fn opt_bool_and_tier_knobs_have_a_no_pin_state() {
        let _unset = TempKnob::unset("YOUPIPE_TEST_OPT");
        assert_eq!(opt_bool_knob("YOUPIPE_TEST_OPT"), None);
        assert_eq!(tier_knob("YOUPIPE_TEST_OPT"), None);

        let _empty = TempKnob::set("YOUPIPE_TEST_OPT", "");
        assert_eq!(opt_bool_knob("YOUPIPE_TEST_OPT"), None);
        assert_eq!(tier_knob("YOUPIPE_TEST_OPT"), None);

        let _off = TempKnob::set("YOUPIPE_TEST_OPT", "0");
        assert_eq!(opt_bool_knob("YOUPIPE_TEST_OPT"), Some(false));
        assert_eq!(tier_knob("YOUPIPE_TEST_OPT"), Some(Tier::Off));

        let _on = TempKnob::set("YOUPIPE_TEST_OPT", "1");
        assert_eq!(opt_bool_knob("YOUPIPE_TEST_OPT"), Some(true));
        assert_eq!(tier_knob("YOUPIPE_TEST_OPT"), Some(Tier::On));

        let _explicit = TempKnob::set("YOUPIPE_TEST_OPT", "16");
        assert_eq!(tier_knob("YOUPIPE_TEST_OPT"), Some(Tier::Explicit(16)));
    }

    #[test]
    #[should_panic(expected = "YOUPIPE_TEST_OPT: invalid value \"16384.5\"")]
    fn tier_knob_malformed_panics_with_forms() {
        let _bad = TempKnob::set("YOUPIPE_TEST_OPT", "16384.5");
        tier_knob("YOUPIPE_TEST_OPT");
    }

    #[test]
    fn cap_knob_grammar() {
        let _unset = TempKnob::unset("YOUPIPE_TEST_CAP");
        assert_eq!(cap_knob("YOUPIPE_TEST_CAP", DEFAULT_CAP), DEFAULT_CAP);
        assert_eq!(cap_knob("YOUPIPE_TEST_CAP", 0), 0);

        let _empty = TempKnob::set("YOUPIPE_TEST_CAP", "");
        assert_eq!(cap_knob("YOUPIPE_TEST_CAP", 0), 0);

        let _off = TempKnob::set("YOUPIPE_TEST_CAP", "0");
        assert_eq!(cap_knob("YOUPIPE_TEST_CAP", DEFAULT_CAP), 0);

        let _on = TempKnob::set("YOUPIPE_TEST_CAP", "1");
        assert_eq!(cap_knob("YOUPIPE_TEST_CAP", 0), DEFAULT_CAP);

        let _cap = TempKnob::set("YOUPIPE_TEST_CAP", "16");
        assert_eq!(cap_knob("YOUPIPE_TEST_CAP", DEFAULT_CAP), 16);
    }

    #[test]
    #[should_panic(expected = "YOUPIPE_TEST_CAP: invalid value \"4097\"")]
    fn cap_knob_out_of_range_panics_with_forms() {
        let _bad = TempKnob::set("YOUPIPE_TEST_CAP", "4097");
        cap_knob("YOUPIPE_TEST_CAP", DEFAULT_CAP);
    }

    #[test]
    fn decimal_knobs_grammar() {
        let _unset = TempKnob::unset("YOUPIPE_TEST_DEC");
        assert_eq!(u32_knob("YOUPIPE_TEST_DEC", 32), 32);
        assert_eq!(opt_usize_knob("YOUPIPE_TEST_DEC"), None);

        let _empty = TempKnob::set("YOUPIPE_TEST_DEC", "");
        assert_eq!(u32_knob("YOUPIPE_TEST_DEC", 32), 32);
        assert_eq!(opt_usize_knob("YOUPIPE_TEST_DEC"), None);

        let _zero = TempKnob::set("YOUPIPE_TEST_DEC", "0");
        assert_eq!(u32_knob("YOUPIPE_TEST_DEC", 32), 0);
        assert_eq!(opt_usize_knob("YOUPIPE_TEST_DEC"), Some(0));

        let _value = TempKnob::set("YOUPIPE_TEST_DEC", "2048");
        assert_eq!(u32_knob("YOUPIPE_TEST_DEC", 32), 2048);
        assert_eq!(opt_usize_knob("YOUPIPE_TEST_DEC"), Some(2048));
    }

    #[test]
    #[should_panic(expected = "YOUPIPE_TEST_DEC: invalid value \"off\"")]
    fn decimal_knob_malformed_panics_with_forms() {
        let _bad = TempKnob::set("YOUPIPE_TEST_DEC", "off");
        u32_knob("YOUPIPE_TEST_DEC", 32);
    }

    #[test]
    fn spell_knob_maps_spellings_and_rejects_the_rest() {
        let _unset = TempKnob::unset("YOUPIPE_TEST_SPELL");
        assert_eq!(spell_knob("YOUPIPE_TEST_SPELL", 7, &[("a", 1)], "\"a\""), 7);

        let _empty = TempKnob::set("YOUPIPE_TEST_SPELL", "");
        assert_eq!(spell_knob("YOUPIPE_TEST_SPELL", 7, &[("a", 1)], "\"a\""), 7);

        let _hit = TempKnob::set("YOUPIPE_TEST_SPELL", "a");
        assert_eq!(spell_knob("YOUPIPE_TEST_SPELL", 7, &[("a", 1)], "\"a\""), 1);
    }

    #[test]
    #[should_panic(
        expected = "YOUPIPE_TEST_SPELL: invalid value \"b\" (leave unset/empty for the default, \
                    or use \"a\")"
    )]
    fn spell_knob_malformed_panics_with_forms() {
        let _bad = TempKnob::set("YOUPIPE_TEST_SPELL", "b");
        spell_knob("YOUPIPE_TEST_SPELL", 7, &[("a", 1)], "\"a\"");
    }
}
