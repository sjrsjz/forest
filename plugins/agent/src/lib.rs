pub mod content;
pub mod context;
mod delivery;
pub mod memory;
pub mod output;
pub mod provider;
mod state;
pub mod tools;
pub mod types;
mod workflow;
use forest_onebot::{
    cq,
    forest::{self as onebot, GroupMessage},
    message::Segment,
};
use forest_protocol::{manifest::callers, *};
use forest_sdk::{Handlers, Module, host};
use state::*;
use std::{cell::RefCell, collections::BTreeMap, rc::Rc};
use types::*;

#[derive(Clone, Debug, forest_serde::DeriveSchema, forest_serde::DeriveValue)]
pub enum LifecycleError {
    Host(forest_sdk::HostError),
    InvalidWindow { high_water: i64, low_water: i64 },
}
impl From<forest_sdk::HostError> for LifecycleError {
    fn from(error: forest_sdk::HostError) -> Self {
        Self::Host(error)
    }
}

pub struct Agent {
    object: Token,
    settings: Settings,
    sessions: RefCell<BTreeMap<i64, Shared>>,
}
impl Module for Agent {
    type LifecycleError = LifecycleError;

    async fn create(context: CreateContext) -> Result<Self, Self::LifecycleError> {
        let settings: Settings =
            host::config_get(context.object.clone(), "/settings".parse().unwrap())
                .await
                .map_err(forest_sdk::HostError::Dispatch)?
                .map_err(forest_sdk::HostError::Service)?;
        if settings.low_water <= 0 || settings.high_water <= settings.low_water {
            return Err(LifecycleError::InvalidWindow {
                high_water: settings.high_water,
                low_water: settings.low_water,
            });
        }
        let snapshots: Vec<Snapshot> =
            host::config_get(context.object.clone(), "/state/sessions".parse().unwrap())
                .await
                .map_err(forest_sdk::HostError::Dispatch)?
                .map_err(forest_sdk::HostError::Service)?;
        Ok(Self {
            object: context.object,
            settings,
            sessions: RefCell::new(
                snapshots
                    .into_iter()
                    .map(|s| (s.group, Rc::new(RefCell::new(Session::restore(s)))))
                    .collect(),
            ),
        })
    }
    fn handlers() -> Handlers<Self> {
        Handlers::new()
            .with(
                "/group_message".parse().unwrap(),
                callers(vec![SubjectPattern::Path(onebot::OBJECT.parse().unwrap())]),
                Self::on_message,
            )
            .with(
                "/status".parse().unwrap(),
                callers(vec![SubjectPattern::Path("/user/admin".parse().unwrap())]),
                Self::status,
            )
    }
    async fn destroy(self: Rc<Self>) -> Result<(), Self::LifecycleError> {
        let snapshots = self
            .sessions
            .borrow()
            .values()
            .map(|s| s.borrow().data.clone())
            .collect::<Vec<_>>();
        host::config_set(
            self.object.clone(),
            "/state/sessions".parse().unwrap(),
            &snapshots,
        )
        .await
        .map_err(forest_sdk::HostError::Dispatch)?
        .map_err(forest_sdk::HostError::Service)?;
        Ok(())
    }
}
impl Agent {
    async fn on_message(
        self: Rc<Self>,
        _: CallContext,
        message: GroupMessage,
    ) -> Result<(), Error> {
        // Self echoes refer to generated turns via /delivery; never create duplicate dialogue.
        if message.user_id == message.self_id
            || !self.settings.allowed_groups.contains(&message.group_id)
        {
            return Ok(());
        }
        let trigger = cq::segments(&message.message)
            .map_err(|e| Error::Protocol(e.to_string()))?
            .iter()
            .any(|s| matches!(s,Segment::At {qq} if qq==&message.self_id.to_string()));
        let session = self
            .sessions
            .borrow_mut()
            .entry(message.group_id)
            .or_insert_with(|| {
                Rc::new(RefCell::new(Session::new(
                    message.group_id,
                    message.self_id,
                )))
            })
            .clone();
        {
            let mut s = session.borrow_mut();
            s.data.pending.push(Queued {
                message,
                accepted: None,
                trigger,
                restored: false,
            });
            if s.owned {
                return Ok(());
            }
            s.owned = true;
        }
        let _owner = Owner(session.clone());
        loop {
            let result = self.drive(&session).await;
            if let Err(error) = &result {
                let report = session.borrow_mut().fail_activation();
                self.note(&session, format!("{error:?}")).await;
                if report {
                    self.report(&session, &format!("{error:?}")).await;
                }
                // A new @ received while reporting owns a new attempt.
                if session.borrow().has_trigger() {
                    continue;
                }
            }
            return result;
        }
    }
    async fn status(self: Rc<Self>, _: CallContext, _: ()) -> Result<Vec<Status>, Error> {
        Ok(self
            .sessions
            .borrow()
            .values()
            .map(|s| {
                let s = s.borrow();
                Status {
                    group: s.data.group,
                    working: s.working,
                    window_units: s.data.window.iter().map(Block::size).sum::<usize>() as i64,
                    queued: (s.data.pending.len() + s.data.staged.len()) as i64,
                    diagnostics: s.data.diagnostics.clone(),
                }
            })
            .collect())
    }
}
forest_sdk::export_module!(super::Agent);
fn dependency<I: AsSchema, O: AsSchema>(object: &str, interface: &str) -> InterfaceUse {
    InterfaceUse {
        object: object.parse().unwrap(),
        interface: interface.parse().unwrap(),
        input: I::as_schema(),
        output: O::as_schema(),
    }
}
pub fn manifest() -> Manifest {
    let config = AccessPolicy {
        readers: vec![SubjectPattern::SelfModule],
        writers: vec![SubjectPattern::Path("/user/admin".parse().unwrap())],
        callers: vec![],
    };
    Manifest {
        events: vec![],
        activated: None,
        package: PackageInfo {
            id: OBJECT.parse().unwrap(),
            version: "0.1.0".into(),
            name: Some("Group Agent".into()),
            description: Some(
                "One working loop per group, queued continuation and append-only active context"
                    .into(),
            ),
            ..Default::default()
        },
        module: "module.wasm".into(),
        lifecycle_error: <Agent as Module>::LifecycleError::as_schema(),
        configs: vec![
            ConfigDeclaration {
                key: "/settings".parse().unwrap(),
                schema: Settings::as_schema(),
                default: Settings::default().as_value(),
                access: config,
            },
            ConfigDeclaration {
                key: "/state/sessions".parse().unwrap(),
                schema: Vec::<Snapshot>::as_schema(),
                default: Vec::<Snapshot>::new().as_value(),
                access: AccessPolicy {
                    readers: vec![SubjectPattern::SelfModule],
                    writers: vec![SubjectPattern::SelfModule],
                    callers: vec![],
                },
            },
        ],
        provides: Agent::handlers().declarations(),
        uses: vec![
            dependency::<memory::Incoming, Result<memory::Accepted, memory::Error>>(
                memory::OBJECT,
                "/accept",
            ),
            dependency::<Vec<content::MemoryId>, Result<(), memory::Error>>(
                memory::OBJECT,
                "/archive",
            ),
            dependency::<Vec<memory::RecallLink>, Result<(), memory::Error>>(
                memory::OBJECT,
                "/link",
            ),
            dependency::<memory::Delivery, Result<(), memory::Error>>(memory::OBJECT, "/delivery"),
            dependency::<content::MemoryId, Result<memory::Region, memory::Error>>(
                memory::OBJECT,
                "/recall",
            ),
            dependency::<memory::Project, Result<memory::Projection, memory::Error>>(
                memory::OBJECT,
                "/project",
            ),
            dependency::<context::FormatInput, Result<Vec<provider::Message>, context::Error>>(
                context::OBJECT,
                context::FORMAT,
            ),
            dependency::<i64, Result<provider::Capabilities, provider::Error>>(
                provider::OBJECT,
                provider::GROUP_CAPABILITIES,
            ),
            dependency::<provider::GroupRequest, Result<provider::Completion, provider::GroupError>>(
                provider::OBJECT,
                provider::GROUP_COMPLETE,
            ),
            dependency::<(), Result<tools::Catalog, tools::Error>>(tools::OBJECT, "/describe"),
            dependency::<tools::Invocation, Result<String, tools::Error>>(tools::OBJECT, "/invoke"),
            dependency::<output::GroupOutput, Result<onebot::SentMessage, output::Error>>(
                output::OBJECT,
                output::SEND,
            ),
            dependency::<output::MarkdownOutput, Result<output::DeliveryReport, output::Error>>(
                output::OBJECT,
                output::SEND_MARKDOWN,
            ),
        ],
        subscriptions: vec![EventSubscription {
            source: onebot::OBJECT.parse().unwrap(),
            event: onebot::GROUP_MESSAGE.parse().unwrap(),
            interface: "/group_message".parse().unwrap(),
        }],
    }
}
