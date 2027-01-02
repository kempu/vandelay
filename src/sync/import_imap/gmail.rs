/*
 * SPDX-FileCopyrightText: 2020 Stalwart Labs LLC <hello@stalw.art>
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

//! Gmail shows one message as a copy in every folder whose label it carries, and once more in
//! "All Mail". Read folder by folder, the archive would hold each of those copies as a message
//! of its own, and so would the target. Every message is in exactly one of All Mail, Spam and
//! Trash, so only those three are read, and `X-GM-LABELS` says which folders a message is in.

use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap};

use crate::error::Error;
use crate::imap::name::{canonicalise_inbox, decode_mailbox_name};

use super::folders::ResolvedFolder;

pub const CAPABILITY: &str = "X-GM-EXT-1";
pub const LABELS: &str = "X-GM-LABELS";

/// The folders whose messages are read.
#[derive(Debug)]
pub struct Plan {
    pub all_mail: String,
    pub junk: Option<String>,
    pub trash: Option<String>,
}

impl Plan {
    pub fn reads(&self, folder: &str) -> bool {
        folder == self.all_mail
            || self.junk.as_deref() == Some(folder)
            || self.trash.as_deref() == Some(folder)
    }
}

/// Picks the folders to read, and leaves in `folders` the ones the archive gets: Starred and
/// Important are keywords, and All Mail becomes the home of what no label files: the archive.
pub fn plan(folders: &mut Vec<ResolvedFolder>) -> Result<Plan, Error> {
    let named = |role: &str| {
        folders
            .iter()
            .find(|f| f.role == Some(role))
            .map(|f| f.name.clone())
    };
    let plan = Plan {
        all_mail: named("all").ok_or_else(|| {
            Error::Partial(
                "Gmail does not show \"All Mail\" over IMAP, so mail without a label cannot be \
                 read; turn on \"Show in IMAP\" for All Mail in the mailbox's label settings"
                    .to_owned(),
            )
        })?,
        junk: named("junk"),
        trash: named("trash"),
    };
    folders.retain(|f| !matches!(f.role, Some("flagged" | "important")));
    for folder in folders.iter_mut().filter(|f| f.name == plan.all_mail) {
        folder.role = Some("archive");
        folder.leaf = "Archive".to_owned();
    }
    Ok(plan)
}

/// Files a message of All Mail under its labels.
pub struct LabelMap {
    mailboxes: HashMap<String, i64>,
    sent: Option<i64>,
    drafts: Option<i64>,
    unlabelled: i64,
    unknown: RefCell<BTreeSet<String>>,
}

impl LabelMap {
    /// `local_ids` are the archive's mailboxes by folder name.
    pub fn new(
        folders: &[ResolvedFolder],
        plan: &Plan,
        local_ids: &HashMap<String, i64>,
    ) -> Result<LabelMap, Error> {
        let by_role = |role: &str| {
            folders
                .iter()
                .find(|f| f.role == Some(role))
                .and_then(|f| local_ids.get(&f.name).copied())
        };
        Ok(LabelMap {
            mailboxes: folders
                .iter()
                .filter_map(|f| local_ids.get(&f.name).map(|id| (f.name.clone(), *id)))
                .collect(),
            sent: by_role("sent"),
            drafts: by_role("drafts"),
            unlabelled: *local_ids.get(&plan.all_mail).ok_or_else(|| {
                Error::Partial(format!("mailbox {:?} missing from archive", plan.all_mail))
            })?,
            unknown: RefCell::new(BTreeSet::new()),
        })
    }

    pub fn mailbox_ids(&self, labels: &[String]) -> Vec<i64> {
        let mut ids: Vec<i64> = labels.iter().filter_map(|l| self.mailbox(l)).collect();
        ids.sort_unstable();
        ids.dedup();
        if ids.is_empty() {
            ids.push(self.unlabelled);
        }
        ids
    }

    fn mailbox(&self, label: &str) -> Option<i64> {
        let found = match label.to_ascii_lowercase().as_str() {
            "\\inbox" => self.mailboxes.get("INBOX").copied(),
            "\\sent" => self.sent,
            "\\draft" | "\\drafts" => self.drafts,
            system if system.starts_with('\\') => return None,
            _ => self
                .mailboxes
                .get(&canonicalise_inbox(label))
                .or_else(|| {
                    decode_mailbox_name(label)
                        .ok()
                        .and_then(|decoded| self.mailboxes.get(&decoded))
                })
                .copied(),
        };
        if found.is_none() {
            self.unknown.borrow_mut().insert(label.to_owned());
        }
        found
    }

    /// Labels that Gmail does not show as folders, so their messages were filed without them.
    pub fn take_unknown(&self) -> Vec<String> {
        self.unknown.take().into_iter().collect()
    }
}

/// `\Starred` needs nothing here: Gmail also sends it as the `\Flagged` flag.
pub fn add_keywords(labels: &[String], keywords: &mut Vec<String>) {
    if labels.iter().any(|l| l.eq_ignore_ascii_case("\\Important"))
        && !keywords.iter().any(|k| k == "$important")
    {
        keywords.push("$important".to_owned());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn folder(name: &str, role: Option<&'static str>) -> ResolvedFolder {
        ResolvedFolder {
            name: name.to_owned(),
            leaf: name.rsplit('/').next().unwrap().to_owned(),
            parent_path: None,
            delimiter: Some('/'),
            role,
            subscribed: true,
            status: None,
        }
    }

    fn gmail() -> Vec<ResolvedFolder> {
        vec![
            folder("INBOX", Some("inbox")),
            folder("Bills/Ööbik", None),
            folder("[Gmail]/All Mail", Some("all")),
            folder("[Gmail]/Drafts", Some("drafts")),
            folder("[Gmail]/Important", Some("important")),
            folder("[Gmail]/Sent Mail", Some("sent")),
            folder("[Gmail]/Spam", Some("junk")),
            folder("[Gmail]/Starred", Some("flagged")),
            folder("[Gmail]/Trash", Some("trash")),
        ]
    }

    fn label_map() -> LabelMap {
        let mut folders = gmail();
        let plan = plan(&mut folders).unwrap();
        let ids = folders
            .iter()
            .enumerate()
            .map(|(i, f)| (f.name.clone(), i as i64 + 1))
            .collect();
        LabelMap::new(&folders, &plan, &ids).unwrap()
    }

    fn ids(map: &LabelMap, labels: &[&str]) -> Vec<i64> {
        map.mailbox_ids(&labels.iter().map(|l| (*l).to_owned()).collect::<Vec<_>>())
    }

    #[test]
    fn reads_each_message_once_and_keeps_label_folders() {
        let mut folders = gmail();
        let plan = plan(&mut folders).unwrap();
        let read: Vec<&str> = folders
            .iter()
            .map(|f| f.name.as_str())
            .filter(|n| plan.reads(n))
            .collect();
        assert_eq!(read, ["[Gmail]/All Mail", "[Gmail]/Spam", "[Gmail]/Trash"]);
        assert_eq!(folders.len(), 7);
        let all = folders.iter().find(|f| f.name == plan.all_mail).unwrap();
        assert_eq!((all.leaf.as_str(), all.role), ("Archive", Some("archive")));
    }

    #[test]
    fn refuses_a_mailbox_that_hides_all_mail() {
        let mut folders = gmail();
        folders.retain(|f| f.role != Some("all"));
        let err = plan(&mut folders).unwrap_err().to_string();
        assert!(err.contains("Show in IMAP"), "{err}");
    }

    #[test]
    fn files_a_message_under_every_label() {
        let map = label_map();
        assert_eq!(
            ids(&map, &["\\Inbox", "\\Important", "Bills/Ööbik"]),
            [1, 2]
        );
        assert_eq!(ids(&map, &["\\Sent", "\\Draft"]), [4, 5]);
        // The same name as Gmail writes it in modified UTF-7.
        assert_eq!(ids(&map, &["Bills/&ANYA9g-bik"]), [2]);
        assert!(map.take_unknown().is_empty());
    }

    #[test]
    fn mail_without_a_folder_goes_to_the_archive() {
        let map = label_map();
        assert_eq!(ids(&map, &[]), [3]);
        assert_eq!(ids(&map, &["\\Starred", "\\Important"]), [3]);
        assert!(map.take_unknown().is_empty());
        assert_eq!(ids(&map, &["Hidden"]), [3]);
        assert_eq!(map.take_unknown(), ["Hidden"]);
    }

    #[test]
    fn important_becomes_a_keyword_once() {
        let mut keywords = vec!["$seen".to_owned()];
        let labels = ["\\Important".to_owned()];
        add_keywords(&labels, &mut keywords);
        add_keywords(&labels, &mut keywords);
        assert_eq!(keywords, ["$seen", "$important"]);
    }
}
