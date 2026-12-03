use anyhow::{Result, ensure};
use matrix_sdk::ruma::OwnedEventId;

use crate::{event::Event, matrix::RoomInfo};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ScanPlan {
    Preserve,
    Incremental { boundary: Option<OwnedEventId> },
    Full,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ScanState {
    History {
        cursor: Option<String>,
        restart_used: bool,
    },
    Threads {
        root: Option<OwnedEventId>,
    },
    Finished,
    Skipped,
    Failed(String),
}

#[derive(Debug)]
pub struct RoomProgress {
    pub info: RoomInfo,
    pub plan: ScanPlan,
    pub state: ScanState,
}

impl ScanPlan {
    pub fn for_room(
        accessible: bool,
        omitted: bool,
        full: bool,
        unchanged: bool,
    ) -> (Self, ScanState) {
        if !accessible {
            (Self::Preserve, ScanState::Skipped)
        } else if omitted {
            (
                Self::Preserve,
                ScanState::Failed(super::OMITTED_ROOM.into()),
            )
        } else if full {
            (Self::Full, ScanState::ready())
        } else if unchanged {
            (Self::Preserve, ScanState::Finished)
        } else {
            (Self::Incremental { boundary: None }, ScanState::ready())
        }
    }

    pub fn boundary(&self) -> Option<&OwnedEventId> {
        match self {
            Self::Incremental { boundary } => boundary.as_ref(),
            _ => None,
        }
    }

    pub fn history_end<'a>(&self, events: &[Event], next: Option<&'a str>) -> Option<&'a str> {
        if self
            .boundary()
            .is_some_and(|boundary| events.iter().any(|e| e.event_id == *boundary))
        {
            None
        } else {
            next
        }
    }
}

impl ScanState {
    pub fn ready() -> Self {
        Self::History {
            cursor: None,
            restart_used: false,
        }
    }

    pub fn active(&self) -> bool {
        matches!(self, Self::History { .. } | Self::Threads { .. })
    }

    #[cfg(test)]
    pub fn cursor(&self) -> Option<&str> {
        match self {
            Self::History { cursor, .. } => cursor.as_deref(),
            _ => None,
        }
    }

    pub fn can_restart(&self) -> bool {
        matches!(
            self,
            Self::History {
                cursor: Some(_),
                restart_used: false
            }
        )
    }

    pub fn after_page(&self, next: Option<&str>) -> Result<Self> {
        let Self::History { restart_used, .. } = self else {
            anyhow::bail!("room is not paginating history");
        };
        Ok(match next {
            Some(cursor) => Self::History {
                cursor: Some(cursor.to_owned()),
                restart_used: *restart_used,
            },
            None => Self::Threads { root: None },
        })
    }

    pub fn restarted(&self) -> Result<Self> {
        ensure!(
            self.can_restart(),
            "room has no restartable history cursor or retry budget exhausted"
        );
        Ok(Self::History {
            cursor: None,
            restart_used: true,
        })
    }

    pub fn require_threads(&self) -> Result<()> {
        ensure!(
            matches!(self, Self::Threads { .. }),
            "room is not backfilling threads"
        );
        Ok(())
    }

    pub fn after_thread_page(
        &self,
        root: &matrix_sdk::ruma::EventId,
        end: ThreadPageEnd,
    ) -> Result<Self> {
        let Self::Threads { root: active } = self else {
            anyhow::bail!("room is not backfilling threads");
        };
        ensure!(
            active.as_deref().is_none_or(|active| active == root),
            "another thread is still being backfilled"
        );
        Ok(match end {
            ThreadPageEnd::More => Self::Threads {
                root: Some(root.to_owned()),
            },
            ThreadPageEnd::Exhausted { .. } => Self::Threads { root: None },
            ThreadPageEnd::Cycle => Self::Failed("homeserver repeated a thread cursor".into()),
        })
    }

    pub fn error(&self) -> Option<&str> {
        match self {
            Self::Failed(error) => Some(error),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ThreadPageEnd {
    More,
    Exhausted { empty: bool },
    Cycle,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HistoryPublication {
    Replace,
    Extend,
    Preserve,
}

impl ScanPlan {
    pub fn publication(&self, state: &ScanState) -> Result<HistoryPublication> {
        ensure!(!state.active(), "room has unfinished synchronization");
        Ok(match (self, state) {
            (Self::Full, ScanState::Finished) => HistoryPublication::Replace,
            (Self::Preserve, _) => HistoryPublication::Preserve,
            _ => HistoryPublication::Extend,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn planning_and_publication_table() {
        use HistoryPublication::{Extend, Preserve, Replace};
        use ScanPlan::{Full, Incremental};
        let incremental = Incremental { boundary: None };
        let failed = ScanState::Failed("unavailable".into());
        for (accessible, omitted, full, unchanged, plan, state, publication) in [
            (
                true,
                false,
                false,
                false,
                incremental.clone(),
                ScanState::ready(),
                None,
            ),
            (
                true,
                false,
                false,
                true,
                ScanPlan::Preserve,
                ScanState::Finished,
                Some(Preserve),
            ),
            (true, false, true, true, Full, ScanState::ready(), None),
            (
                true,
                true,
                true,
                false,
                ScanPlan::Preserve,
                ScanState::Failed(super::super::OMITTED_ROOM.into()),
                Some(Preserve),
            ),
            (
                false,
                false,
                true,
                false,
                ScanPlan::Preserve,
                ScanState::Skipped,
                Some(Preserve),
            ),
        ] {
            let actual = ScanPlan::for_room(accessible, omitted, full, unchanged);
            assert_eq!(actual, (plan.clone(), state.clone()));
            assert_eq!(plan.publication(&state).ok(), publication);
        }
        for (plan, state, publication) in [
            (Full, ScanState::Threads { root: None }, None),
            (Full, ScanState::Finished, Some(Replace)),
            (Full, failed.clone(), Some(Extend)),
            (incremental.clone(), ScanState::Finished, Some(Extend)),
            (incremental, failed, Some(Extend)),
        ] {
            assert_eq!(plan.publication(&state).ok(), publication);
        }
    }

    #[test]
    fn history_transition_table() {
        let ready = ScanState::ready();
        let paginating = ready.after_page(Some("first")).unwrap();
        let restarted = paginating.restarted().unwrap();
        let resumed = restarted.after_page(Some("first")).unwrap();
        for (state, can_restart, can_page, can_finish_threads) in [
            (ready, false, true, false),
            (paginating, true, true, false),
            (restarted, false, true, false),
            (resumed, false, true, false),
            (ScanState::Threads { root: None }, false, false, true),
            (ScanState::Finished, false, false, false),
            (ScanState::Skipped, false, false, false),
            (ScanState::Failed("unavailable".into()), false, false, false),
        ] {
            assert_eq!(state.can_restart(), can_restart);
            assert_eq!(state.restarted().is_ok(), can_restart);
            assert_eq!(state.after_page(Some("next")).is_ok(), can_page);
            assert_eq!(
                state.after_page(None).ok(),
                can_page.then_some(ScanState::Threads { root: None })
            );
            assert_eq!(state.require_threads().is_ok(), can_finish_threads);
        }
    }
}
