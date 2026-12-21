//! Remedies (layerfs-project#227 §2.4, D6): a declared entry, never free
//! text. A remedy is emitted only when the proof table names a test that
//! reaches its finding, runs its steps and sees the node `ok`;
//! [`Remedy::proven`] gives None for any other id, and the probe then
//! answers `no_fix_reason`.
//!
//! `call` and `args` are primary (SDKs and MCP call them); the shell line
//! (`argv`) is derived from the call table in `layerfs-api`, above this
//! crate, when the answer is made.
use layerfs_protocol::sdk::SdkValue;

/// How much a step changes (today's vocabulary).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Safety {
    /// Reads only.
    Read,
    /// Changes nothing anyone is using.
    Safe,
    /// Interrupts something (ends an admission, stops a Sandbox).
    Disruptive,
    /// Loses data (uncommitted changes, a Store's content).
    Destructive,
}

impl Safety {
    /// Every safety level, in order of increasing impact.
    pub const ALL: [Safety; 4] = [
        Safety::Read,
        Safety::Safe,
        Safety::Disruptive,
        Safety::Destructive,
    ];

    /// Its word.
    pub fn word(self) -> &'static str {
        match self {
            Safety::Read => "read",
            Safety::Safe => "safe",
            Safety::Disruptive => "disruptive",
            Safety::Destructive => "destructive",
        }
    }

    /// The safety level whose word is `word`.
    pub fn named(word: &str) -> Option<Safety> {
        Self::ALL.into_iter().find(|safety| safety.word() == word)
    }
}

/// One step: a call of the call table with its arguments.
#[derive(Clone, Debug, PartialEq)]
pub struct Step {
    /// The call, `<family>.<verb>` as `calls.json` names it
    /// (`store.repair-mount-holders`).
    pub call: &'static str,
    /// Its arguments, keyed as the call table declares them, filled only
    /// from names the doctor observed.
    pub args: SdkValue,
    /// What it changes.
    pub safety: Safety,
}

/// A proven remedy.
#[derive(Clone, Debug, PartialEq)]
pub struct Remedy {
    /// Its id, a key of [`PROOFS`].
    pub id: &'static str,
    /// Its steps, in order.
    pub steps: Vec<Step>,
    /// What is lost or interrupted, filled from the evidence.
    pub impact: String,
    /// The test that proves it, from [`PROOFS`].
    pub proven_by: &'static str,
}

impl Remedy {
    /// The remedy `id` with `steps`, when [`PROOFS`] names its proof; None
    /// otherwise (D6).
    pub fn proven(id: &'static str, steps: Vec<Step>, impact: impl Into<String>) -> Option<Self> {
        let proof = PROOFS.iter().find(|proof| proof.remedy == id)?;
        Some(Remedy {
            id,
            steps,
            impact: impact.into(),
            proven_by: proof.test,
        })
    }

    /// Its worst step's safety.
    pub fn safety(&self) -> Safety {
        (self.steps.iter().map(|step| step.safety))
            .max()
            .unwrap_or(Safety::Read)
    }
}

/// One proof: a remedy id and the test that proves it,
/// `<path from the crate root>::<test function>`
/// (`tests/standalone/doctor_remedy_proofs.rs::store_mount_holders_settle_release`).
/// The remedy-table test fails when the file or function is absent or the
/// function is `#[ignore]`d.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Proof {
    /// The remedy's id.
    pub remedy: &'static str,
    /// Its proof test.
    pub test: &'static str,
}

/// Every proven remedy.
pub const PROOFS: &[Proof] = &[
    Proof {
        remedy: "store.mount_holders.settle_release",
        test: "tests/standalone/doctor_remedy_proofs.rs::store_mount_holders_settle_release",
    },
    Proof {
        remedy: "sandbox.remove_dangling",
        test: "tests/standalone/doctor_remedy_proofs.rs::sandbox_remove_dangling",
    },
    Proof {
        remedy: "store.leftovers.compact",
        test: "tests/standalone/doctor_remedy_proofs.rs::store_leftovers_compact",
    },
    Proof {
        remedy: "store.format.upgrade",
        test: "tests/standalone/doctor_remedy_proofs.rs::store_format_upgrade",
    },
];

/// The proof entry for `remedy`, when `PROOFS` contains it.
pub(crate) fn proof_of(remedy: &str) -> Option<&'static Proof> {
    PROOFS.iter().find(|proof| proof.remedy == remedy)
}

/// Allowed call and call-table argument fields for one proven remedy step.
struct StepSpec {
    remedy: &'static str,
    call: &'static str,
    required: &'static [&'static str],
    allowed: &'static [&'static str],
}

const STEP_SPECS: &[StepSpec] = &[
    StepSpec {
        remedy: "store.mount_holders.settle_release",
        call: "store.repair_mount_holders",
        required: &["project", "branch", "action"],
        allowed: &[
            "project",
            "branch",
            "action",
            "op",
            "expect_dead",
            "force",
            "limit",
            "cursor",
        ],
    },
    StepSpec {
        remedy: "sandbox.remove_dangling",
        call: "sandbox.remove",
        required: &["sandbox"],
        allowed: &["sandbox", "force"],
    },
    StepSpec {
        remedy: "store.leftovers.compact",
        call: "store.compact",
        required: &["store"],
        allowed: &["store"],
    },
    StepSpec {
        remedy: "store.format.upgrade",
        call: "store.upgrade",
        required: &["store"],
        allowed: &["store"],
    },
];

/// Validates a remote step's `call` and `args` against the host's proven
/// remedy step specification; returns the static call name when valid.
pub(crate) fn validate_step_call(
    remedy_id: &str,
    call: &str,
    args: &SdkValue,
) -> Option<&'static str> {
    let spec = STEP_SPECS
        .iter()
        .find(|spec| spec.remedy == remedy_id && spec.call == call)?;
    let SdkValue::Map(fields) = args else {
        return None;
    };
    let mut seen: Vec<&str> = Vec::with_capacity(fields.len());
    for (key, _) in fields {
        let key = key.as_str();
        if !spec.allowed.contains(&key) || seen.contains(&key) {
            return None;
        }
        seen.push(key);
    }
    for req in spec.required {
        let present = fields
            .iter()
            .find(|(key, _)| key == req)
            .is_some_and(|(_, value)| *value != SdkValue::Null);
        if !present {
            return None;
        }
    }
    Some(spec.call)
}
