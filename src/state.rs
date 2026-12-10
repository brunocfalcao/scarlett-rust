use laravel::db::{AnyRow, Decode};

macro_rules! stored_enum {
    ($(#[$meta:meta])* $name:ident { $($variant:ident => $text:literal),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum $name {
            $($variant),+
        }

        impl $name {
            pub const ALL: &'static [Self] = &[$(Self::$variant),+];

            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $text),+
                }
            }

            pub fn parse(value: &str) -> Option<Self> {
                match value {
                    $($text => Some(Self::$variant),)+
                    _ => None,
                }
            }
        }

        impl std::fmt::Display for $name {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str(self.as_str())
            }
        }

        impl Decode for $name {
            fn decode(row: &AnyRow, index: usize) -> laravel::Result<Self> {
                let value = String::decode(row, index)?;

                Self::parse(&value).ok_or_else(|| {
                    laravel::Error::msg(format!("Unknown stored {}: {value}", stringify!($name)))
                })
            }
        }
    };
}

stored_enum! {
    /// Where a step stands. The stored names are the ones PHP Scarlett writes.
    StepState {
        Pending => "pending",
        Queued => "queued",
        Running => "running",
        WaitingForChildren => "waitingforchildren",
        Completed => "completed",
        Skipped => "skipped",
        Failed => "failed",
        Stopped => "stopped",
        Cancelled => "cancelled",
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Pending,
    Queued,
    Running,
    Children,
    Settled,
}

impl StepState {
    pub const fn phase(self) -> Phase {
        match self {
            Self::Pending => Phase::Pending,
            Self::Queued => Phase::Queued,
            Self::Running => Phase::Running,
            Self::WaitingForChildren => Phase::Children,
            Self::Completed | Self::Skipped | Self::Failed | Self::Stopped | Self::Cancelled => Phase::Settled,
        }
    }

    pub const fn is_settled(self) -> bool {
        matches!(self.phase(), Phase::Settled)
    }

    /// Later stages may start after this state.
    pub const fn satisfies_dependency(self) -> bool {
        matches!(self, Self::Completed | Self::Skipped)
    }

    /// Rescue nodes run and the failure hook is registered after this state.
    pub const fn activates_recovery(self) -> bool {
        matches!(self, Self::Failed | Self::Stopped)
    }

    /// Children that have not started are skipped, not cancelled, after this state.
    pub const fn skips_children(self) -> bool {
        matches!(self, Self::Skipped)
    }

    pub const fn can_transition_to(self, to: Self) -> bool {
        use StepState::{Cancelled, Completed, Failed, Pending, Queued, Running, Skipped, Stopped, WaitingForChildren};

        matches!(
            (self, to),
            (Pending, Queued | Skipped | Cancelled)
                | (Queued, Skipped | Running | Cancelled)
                | (WaitingForChildren, Queued)
                | (Running, Queued | WaitingForChildren)
                | (
                    Running | WaitingForChildren,
                    Completed | Skipped | Failed | Stopped | Cancelled
                )
        )
    }
}

stored_enum! {
    /// What a parent that waits on children does next.
    ChildPhase {
        Waiting => "waiting",
        Verifying => "verifying",
    }
}

stored_enum! {
    /// Why a step ended as failed or stopped.
    FailureCause {
        Decided => "decided",
        BudgetExhausted => "budget_exhausted",
        AttemptLost => "attempt_lost",
        HandlerCrashed => "handler_crashed",
        InputResolution => "input_resolution",
        ChildFailed => "child_failed",
        ChildResultMissing => "child_result_missing",
        ResultPersistence => "result_persistence",
        CompletionRejected => "completion_rejected",
    }
}

stored_enum! {
    /// Where a failure hook stands.
    FailureStatus {
        Pending => "pending",
        Queued => "queued",
        Running => "running",
        Completed => "completed",
        Failed => "failed",
        Cancelled => "cancelled",
    }
}

impl FailureStatus {
    pub const fn settled(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }
}
