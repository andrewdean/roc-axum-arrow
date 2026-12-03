//! Opt-in dev hot-reload action replay log (inspired by Joy's dev message replay).
//!
//! When `DEV_REPLAY_FILE` is set (e.g. `.dev-replay.jsonl` in `mise run dev`), every
//! session's boot query and TEA actions are persisted to a lightweight JSONL log.
//! After editing Roc code and restarting the server (~1.8s), any open browser tab's
//! Datastar EventSource reconnects to `/session/{id}/stream` and the host replays that
//! session's recorded actions into the new Roc binary—snapping the UI right back to
//! the exact view, filters, sort, and row selection without reloading.

use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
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
    pub actions: Vec<RecordedAction>,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind")]
enum LogEntry {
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

pub struct ReplayLog {
    path: PathBuf,
    sessions: Mutex<HashMap<String, RecordedSession>>,
}

impl ReplayLog {
    pub fn open(path: impl Into<PathBuf>) -> Self {
        let path = path.into();
        let mut sessions: HashMap<String, RecordedSession> = HashMap::new();

        if let Ok(file) = File::open(&path) {
            for line in BufReader::new(file).lines().map_while(Result::ok) {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let Ok(entry) = serde_json::from_str::<LogEntry>(trimmed) else {
                    continue;
                };
                match entry {
                    LogEntry::Boot { session_id, query } => {
                        let rec = sessions.entry(session_id).or_default();
                        rec.boot_query = query;
                    }
                    LogEntry::Action {
                        session_id,
                        path,
                        signals_json,
                    } => {
                        let rec = sessions.entry(session_id).or_default();
                        if rec.actions.len() >= MAX_ACTIONS_PER_SESSION {
                            rec.actions.remove(0);
                        }
                        rec.actions.push(RecordedAction { path, signals_json });
                    }
                }
            }
        }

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
        self.append(&LogEntry::Boot {
            session_id: session_id.to_owned(),
            query: query.to_owned(),
        });
    }

    pub fn record_action(&self, session_id: &str, path: &str, signals_json: &str) {
        if path == "/init" {
            return;
        }
        if let Ok(mut map) = self.sessions.lock() {
            let rec = map.entry(session_id.to_owned()).or_default();
            if rec.actions.len() >= MAX_ACTIONS_PER_SESSION {
                rec.actions.remove(0);
            }
            rec.actions.push(RecordedAction {
                path: path.to_owned(),
                signals_json: signals_json.to_owned(),
            });
        }
        self.append(&LogEntry::Action {
            session_id: session_id.to_owned(),
            path: path.to_owned(),
            signals_json: signals_json.to_owned(),
        });
    }

    pub fn snapshot(&self, session_id: &str) -> Option<RecordedSession> {
        let map = self.sessions.lock().ok()?;
        let rec = map.get(session_id)?;
        if rec.actions.is_empty() && rec.boot_query.is_empty() {
            None
        } else {
            Some(rec.clone())
        }
    }

    fn append(&self, entry: &LogEntry) {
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
            log.record_action("s_tab1", "/set-filter", r#"{"filterKey":"side","filterVal":"BUY"}"#);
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
