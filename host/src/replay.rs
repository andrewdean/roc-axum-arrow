//! Opt-in dev hot-reload action replay log.
//!
//! When `DEV_REPLAY_FILE` is set (e.g. `.dev-replay.jsonl` in `mise run dev`), every
//! session's boot query and TEA actions are persisted to a lightweight JSONL log.
//! After editing Roc code and restarting the server (~1.8s), any open browser tab's
//! Datastar EventSource reconnects to `/session/{id}/stream` and the host replays that
//! session's recorded actions into the new Roc binary—snapping the UI right back to
//! the exact view, filters, sort, and row selection without reloading.

use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, VecDeque},
    fs::{File, OpenOptions},
    io::{BufRead, BufReader, Write},
    path::PathBuf,
    sync::Mutex,
};

const MAX_ACTIONS_PER_SESSION: usize = 200;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RecordedAction {
    pub path: String,
    pub signals_json: String,
}

#[derive(Debug, Clone, Default)]
pub struct RecordedSession {
    pub boot_query: String,
    pub actions: VecDeque<RecordedAction>,
}

impl RecordedSession {
    fn push_action(&mut self, action: RecordedAction) {
        if self.actions.len() >= MAX_ACTIONS_PER_SESSION {
            self.actions.pop_front();
        }
        self.actions.push_back(action);
    }
}

#[derive(Deserialize)]
#[serde(tag = "kind")]
enum LogEntryOwned {
    Boot {
        session_id: String,
        query: String,
    },
    Action {
        session_id: String,
        path: String,
        signals_json: String,
    },
}

#[derive(Serialize)]
#[serde(tag = "kind")]
enum LogEntryRef<'a> {
    Boot {
        session_id: &'a str,
        query: &'a str,
    },
    Action {
        session_id: &'a str,
        path: &'a str,
        signals_json: &'a str,
    },
}

pub struct ReplayLog {
    path: PathBuf,
    sessions: Mutex<HashMap<String, RecordedSession>>,
}

impl ReplayLog {
    pub fn open(path: impl Into<PathBuf>) -> Self {
        let path = path.into();
        let sessions = File::open(&path)
            .ok()
            .map(|file| {
                BufReader::new(file)
                    .lines()
                    .map_while(Result::ok)
                    .filter_map(|line| {
                        let trimmed = line.trim();
                        (!trimmed.is_empty())
                            .then(|| serde_json::from_str::<LogEntryOwned>(trimmed).ok())
                            .flatten()
                    })
                    .fold(HashMap::<String, RecordedSession>::new(), |mut acc, entry| {
                        match entry {
                            LogEntryOwned::Boot { session_id, query } => {
                                acc.entry(session_id).or_default().boot_query = query;
                            }
                            LogEntryOwned::Action {
                                session_id,
                                path,
                                signals_json,
                            } => {
                                acc.entry(session_id)
                                    .or_default()
                                    .push_action(RecordedAction { path, signals_json });
                            }
                        }
                        acc
                    })
            })
            .unwrap_or_default();

        Self {
            path,
            sessions: Mutex::new(sessions),
        }
    }

    pub fn record_boot(&self, session_id: &str, query: &str) {
        if let Ok(mut map) = self.sessions.lock() {
            let rec = map.entry(session_id.to_owned()).or_default();
            if rec.actions.is_empty() {
                rec.boot_query = query.to_owned();
            }
        }
        self.append(&LogEntryRef::Boot { session_id, query });
    }

    pub fn record_action(&self, session_id: &str, path: &str, signals_json: &str) {
        if path == "/init" {
            return;
        }
        if let Ok(mut map) = self.sessions.lock() {
            map.entry(session_id.to_owned())
                .or_default()
                .push_action(RecordedAction {
                    path: path.to_owned(),
                    signals_json: signals_json.to_owned(),
                });
        }
        self.append(&LogEntryRef::Action {
            session_id,
            path,
            signals_json,
        });
    }

    pub fn snapshot(&self, session_id: &str) -> Option<RecordedSession> {
        let map = self.sessions.lock().ok()?;
        let rec = map.get(session_id)?;
        (!(rec.actions.is_empty() && rec.boot_query.is_empty())).then(|| rec.clone())
    }

    fn append(&self, entry: &LogEntryRef<'_>) {
        let Ok(line) = serde_json::to_string(entry) else {
            return;
        };
        if let Ok(mut f) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
        {
            let _ = writeln!(f, "{line}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persists_and_reloads_session_actions() {
        let tmp = std::env::temp_dir().join(format!(
            "roc_axum_replay_test_{}.jsonl",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&tmp);

        {
            let log = ReplayLog::open(&tmp);
            log.record_boot("s_tab1", "view=trades");
            log.record_action(
                "s_tab1",
                "/set-filter",
                r#"{"filterKey":"side","filterVal":"BUY"}"#,
            );
            log.record_action("s_tab1", "/select-row", r#"{"selectedRow":"42"}"#);
        }

        // Simulate server restart: reopen from disk.
        let reopened = ReplayLog::open(&tmp);
        let snap = reopened.snapshot("s_tab1").expect("recorded session");
        assert_eq!(snap.boot_query, "view=trades");
        assert_eq!(snap.actions.len(), 2);
        assert_eq!(snap.actions[0].path, "/set-filter");
        assert_eq!(snap.actions[1].path, "/select-row");

        let _ = std::fs::remove_file(&tmp);
    }
}
