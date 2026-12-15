use async_graphql::{
    ID, InputObject, OneofObject, Result, SimpleObject, Union,
};

use crate::g_rpc::proto::services::parameter_page::v1 as proto;

use super::{
    page_error,
    store::{StoreError, StoreResult},
};

#[derive(Clone, Debug, PartialEq, SimpleObject)]
pub(in crate::graphql) struct ParameterPage {
    pub(super) id: ID,
    pub(super) title: String,
    pub(super) revision: String,
    sub_systems: Vec<ParameterPageSubSystem>,
}

impl ParameterPage {
    #[cfg(test)]
    pub(super) fn new(
        id: ID, revision: String, input: ParameterPageInput,
    ) -> Self {
        Self {
            id,
            title: input.title,
            revision,
            sub_systems: input
                .sub_systems
                .into_iter()
                .map(Into::into)
                .collect(),
        }
    }
}

#[derive(Debug, SimpleObject)]
pub(in crate::graphql) struct ParameterPageSummary {
    pub(super) id: ID,
    pub(super) title: String,
}

impl From<&ParameterPage> for ParameterPageSummary {
    fn from(page: &ParameterPage) -> Self {
        Self {
            id: page.id.clone(),
            title: page.title.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, SimpleObject)]
struct ParameterPageSubSystem {
    title: String,
    tabs: Vec<ParameterPageTab>,
}

#[derive(Clone, Debug, PartialEq, SimpleObject)]
struct ParameterPageTab {
    title: String,
    sub_pages: Vec<ParameterPageSubPage>,
}

#[derive(Clone, Debug, PartialEq, SimpleObject)]
struct ParameterPageSubPage {
    title: String,
    entries: Vec<ParameterPageEntry>,
}

#[derive(Clone, Debug, PartialEq, Union)]
enum ParameterPageEntry {
    Parameter(ParameterPageParameterEntry),
    Comment(ParameterPageCommentEntry),
    Mult(ParameterPageMultEntry),
}

#[derive(Clone, Debug, PartialEq, SimpleObject, InputObject)]
#[graphql(input_name = "ParameterPageParameterEntryInput")]
struct ParameterPageParameterEntry {
    drf: String,
    label: Option<String>,
    #[graphql(default = 1.0)]
    proportion: f64,
    #[graphql(default = true)]
    is_acnet: bool,
}

#[derive(Clone, Debug, PartialEq, SimpleObject, InputObject)]
#[graphql(input_name = "ParameterPageCommentEntryInput")]
struct ParameterPageCommentEntry {
    text: String,
}

#[derive(Clone, Debug, PartialEq, SimpleObject, InputObject)]
#[graphql(input_name = "ParameterPageMultEntryInput")]
struct ParameterPageMultEntry {
    /// Number of following rows to group with this entry.
    number_of_entries: i32,
    #[graphql(default)]
    description: String,
}

#[derive(Debug, InputObject)]
pub(in crate::graphql) struct ParameterPageInput {
    title: String,
    sub_systems: Vec<ParameterPageSubSystemInput>,
}

impl ParameterPageInput {
    pub(super) fn validate(&self) -> Result<()> {
        if self.sub_systems.is_empty() {
            return Err(page_error(
                "BAD_USER_INPUT",
                "A parameter page must have at least one subsystem.",
            ));
        }
        for system in &self.sub_systems {
            if system.tabs.is_empty() {
                return Err(page_error(
                    "BAD_USER_INPUT",
                    "Each subsystem must have at least one tab.",
                ));
            }
            for tab in &system.tabs {
                if tab.sub_pages.is_empty() {
                    return Err(page_error(
                        "BAD_USER_INPUT",
                        "Each tab must have at least one subpage.",
                    ));
                }
                for sub_page in &tab.sub_pages {
                    validate_entries(&sub_page.entries)?;
                }
            }
        }
        Ok(())
    }
}

fn validate_entries(entries: &[ParameterPageEntryInput]) -> Result<()> {
    let mut group_end = 0;
    for (index, entry) in entries.iter().enumerate() {
        match entry {
            ParameterPageEntryInput::Parameter(parameter)
                if parameter.drf.trim().is_empty() =>
            {
                return Err(page_error(
                    "BAD_USER_INPUT",
                    "A parameter entry's drf must be nonblank.",
                ));
            }
            ParameterPageEntryInput::Mult(mult) => {
                let count = usize::try_from(mult.number_of_entries).map_err(|_| {
                    page_error(
                        "BAD_USER_INPUT",
                        "A Mult entry's numberOfEntries must be nonnegative.",
                    )
                })?;
                let first_row = index + 1;
                if count > entries.len() - first_row {
                    return Err(page_error(
                        "BAD_USER_INPUT",
                        "A Mult group must fit within its subpage.",
                    ));
                }
                if index < group_end {
                    return Err(page_error(
                        "BAD_USER_INPUT",
                        "Mult groups cannot overlap.",
                    ));
                }
                group_end = first_row + count;
            }
            _ => {}
        }
    }
    Ok(())
}

#[derive(Debug, InputObject)]
struct ParameterPageSubSystemInput {
    title: String,
    tabs: Vec<ParameterPageTabInput>,
}

impl From<ParameterPageSubSystemInput> for ParameterPageSubSystem {
    fn from(input: ParameterPageSubSystemInput) -> Self {
        Self {
            title: input.title,
            tabs: input.tabs.into_iter().map(Into::into).collect(),
        }
    }
}

#[derive(Debug, InputObject)]
struct ParameterPageTabInput {
    title: String,
    sub_pages: Vec<ParameterPageSubPageInput>,
}

impl From<ParameterPageTabInput> for ParameterPageTab {
    fn from(input: ParameterPageTabInput) -> Self {
        Self {
            title: input.title,
            sub_pages: input.sub_pages.into_iter().map(Into::into).collect(),
        }
    }
}

#[derive(Debug, InputObject)]
struct ParameterPageSubPageInput {
    title: String,
    entries: Vec<ParameterPageEntryInput>,
}

impl From<ParameterPageSubPageInput> for ParameterPageSubPage {
    fn from(input: ParameterPageSubPageInput) -> Self {
        Self {
            title: input.title,
            entries: input.entries.into_iter().map(Into::into).collect(),
        }
    }
}

#[derive(Debug, OneofObject)]
enum ParameterPageEntryInput {
    Parameter(ParameterPageParameterEntry),
    Comment(ParameterPageCommentEntry),
    Mult(ParameterPageMultEntry),
}

impl From<ParameterPageEntryInput> for ParameterPageEntry {
    fn from(input: ParameterPageEntryInput) -> Self {
        match input {
            ParameterPageEntryInput::Parameter(parameter) => {
                Self::Parameter(parameter)
            }
            ParameterPageEntryInput::Comment(comment) => Self::Comment(comment),
            ParameterPageEntryInput::Mult(mult) => Self::Mult(mult),
        }
    }
}

impl From<ParameterPageInput> for proto::PageContent {
    fn from(page: ParameterPageInput) -> Self {
        Self {
            title: page.title,
            sub_systems: page
                .sub_systems
                .into_iter()
                .map(|system| proto::SubSystem {
                    title: system.title,
                    tabs: system
                        .tabs
                        .into_iter()
                        .map(|tab| proto::Tab {
                            title: tab.title,
                            sub_pages: tab
                                .sub_pages
                                .into_iter()
                                .map(|sub_page| proto::SubPage {
                                    title: sub_page.title,
                                    entries: sub_page
                                        .entries
                                        .into_iter()
                                        .map(Into::into)
                                        .collect(),
                                })
                                .collect(),
                        })
                        .collect(),
                })
                .collect(),
        }
    }
}

impl From<ParameterPageEntryInput> for proto::Entry {
    fn from(entry: ParameterPageEntryInput) -> Self {
        use ParameterPageEntryInput::{Comment, Mult, Parameter};
        use proto::entry::Kind;
        let kind = match entry {
            Comment(comment) => {
                Kind::Comment(proto::CommentEntry { text: comment.text })
            }
            Parameter(parameter) => Kind::Parameter(proto::ParameterEntry {
                drf: parameter.drf,
                label: parameter.label,
                proportion: Some(parameter.proportion),
                is_acnet: Some(parameter.is_acnet),
            }),
            Mult(mult) => Kind::Mult(proto::MultEntry {
                number_of_entries: mult.number_of_entries,
                description: mult.description,
            }),
        };
        Self { kind: Some(kind) }
    }
}

impl TryFrom<proto::Page> for ParameterPage {
    type Error = StoreError;

    fn try_from(page: proto::Page) -> StoreResult<Self> {
        if page.id.is_empty() || page.revision.is_empty() {
            return Err(StoreError::Backend(
                "Page response is missing ID or revision".into(),
            ));
        }
        let content = page.content.ok_or_else(|| {
            StoreError::Backend("Page response is missing content".into())
        })?;
        let sub_systems = content
            .sub_systems
            .into_iter()
            .map(|system| {
                let tabs = system
                    .tabs
                    .into_iter()
                    .map(|tab| {
                        let sub_pages = tab
                            .sub_pages
                            .into_iter()
                            .map(|sub_page| {
                                let entries = sub_page
                                    .entries
                                    .into_iter()
                                    .map(TryInto::try_into)
                                    .collect::<StoreResult<_>>()?;
                                Ok(ParameterPageSubPage {
                                    title: sub_page.title,
                                    entries,
                                })
                            })
                            .collect::<StoreResult<_>>()?;
                        Ok(ParameterPageTab {
                            title: tab.title,
                            sub_pages,
                        })
                    })
                    .collect::<StoreResult<_>>()?;
                Ok(ParameterPageSubSystem {
                    title: system.title,
                    tabs,
                })
            })
            .collect::<StoreResult<_>>()?;
        Ok(Self {
            id: ID::from(page.id),
            revision: page.revision,
            title: content.title,
            sub_systems,
        })
    }
}

impl TryFrom<proto::Entry> for ParameterPageEntry {
    type Error = StoreError;

    fn try_from(entry: proto::Entry) -> StoreResult<Self> {
        use proto::entry::Kind;
        match entry.kind {
            Some(Kind::Comment(comment)) => {
                Ok(Self::Comment(ParameterPageCommentEntry {
                    text: comment.text,
                }))
            }
            Some(Kind::Parameter(parameter)) => {
                Ok(Self::Parameter(ParameterPageParameterEntry {
                    drf: parameter.drf,
                    label: parameter.label,
                    proportion: parameter.proportion.unwrap_or(1.0),
                    is_acnet: parameter.is_acnet.unwrap_or(true),
                }))
            }
            Some(Kind::Mult(mult)) => Ok(Self::Mult(ParameterPageMultEntry {
                number_of_entries: mult.number_of_entries,
                description: mult.description,
            })),
            None => Err(StoreError::Backend(
                "Page response entry is missing its kind".into(),
            )),
        }
    }
}
