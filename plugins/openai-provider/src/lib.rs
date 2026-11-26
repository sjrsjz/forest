//! OpenAI-compatible provider, loaded and hot-reloaded as an ordinary Wasm package.
mod provider;
pub mod types;

use crate::types::{
    CAPABILITIES, COMPLETE, Capabilities, Completion, Error, GROUP_CAPABILITIES, GROUP_COMPLETE,
    GROUP_OVERRIDES, GroupError, GroupOverride, GroupRequest, OBJECT, Request, SETTINGS, Settings,
};
use forest_protocol::{manifest::callers, service::HttpRequest, *};
use forest_sdk::{Handlers, Module, host};
use std::{collections::BTreeMap, rc::Rc};

pub struct OpenAi {
    settings: Settings,
    groups: BTreeMap<i64, Settings>,
}

impl Module for OpenAi {
    type LifecycleError = forest_sdk::HostError;

    async fn create(context: CreateContext) -> Result<Self, Self::LifecycleError> {
        let settings =
            host::config_get(context.object.clone(), SETTINGS.parse().unwrap()).await??;
        let overrides: BTreeMap<i64, GroupOverride> =
            host::config_get(context.object, GROUP_OVERRIDES.parse().unwrap()).await??;
        let groups = overrides
            .into_iter()
            .map(|(group, overrides)| (group, overrides.resolve(&settings)))
            .collect();
        Ok(Self { settings, groups })
    }

    fn handlers() -> Handlers<Self> {
        let access = callers(vec![
            SubjectPattern::Path("/module/**".parse().unwrap()),
            SubjectPattern::Path("/user/admin".parse().unwrap()),
        ]);
        Handlers::new()
            .with(COMPLETE.parse().unwrap(), access.clone(), Self::complete)
            .with(
                CAPABILITIES.parse().unwrap(),
                access.clone(),
                Self::capabilities,
            )
            .with(
                GROUP_COMPLETE.parse().unwrap(),
                access.clone(),
                Self::group_complete,
            )
            .with(
                GROUP_CAPABILITIES.parse().unwrap(),
                access,
                Self::group_capabilities,
            )
    }
}

impl OpenAi {
    fn settings_for(&self, group_id: i64) -> &Settings {
        self.groups.get(&group_id).unwrap_or(&self.settings)
    }

    async fn capabilities(self: Rc<Self>, _: CallContext, _: ()) -> Result<Capabilities, Error> {
        Ok(self.settings.capabilities())
    }

    async fn group_capabilities(
        self: Rc<Self>,
        _: CallContext,
        group_id: i64,
    ) -> Result<Capabilities, Error> {
        Ok(self.settings_for(group_id).capabilities())
    }

    async fn complete(
        self: Rc<Self>,
        _: CallContext,
        request: Request,
    ) -> Result<Completion, Error> {
        complete(&self.settings, request).await
    }

    async fn group_complete(
        self: Rc<Self>,
        _: CallContext,
        input: GroupRequest,
    ) -> Result<Completion, GroupError> {
        let settings = self.settings_for(input.group_id);
        if settings.model != input.capabilities.model
            || settings.multimodal != input.capabilities.multimodal
        {
            return Err(GroupError::ModelChanged);
        }
        complete(settings, input.request)
            .await
            .map_err(GroupError::Provider)
    }
}

impl Settings {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            model: self.model.clone(),
            multimodal: self.multimodal,
        }
    }
}

async fn complete(settings: &Settings, request: Request) -> Result<Completion, Error> {
    if settings.api_key.is_empty() || settings.model.is_empty() {
        return Err(Error::NotConfigured);
    }
    let body = provider::encode(settings, &request)?;
    drop(request);
    let response = host::http_request(HttpRequest {
        timeout_ms: None,
        method: "POST".into(),
        url: settings.endpoint.clone(),
        headers: vec![
            (
                "Authorization".into(),
                format!("Bearer {}", settings.api_key),
            ),
            ("Content-Type".into(), "application/json".into()),
        ],
        body,
    })
    .await
    .map_err(|error| Error::Host(error.to_string()))?
    .map_err(|error| Error::Host(error.to_string()))?;
    if !(200..300).contains(&response.status) {
        return Err(Error::Http {
            status: i32::from(response.status),
            request_id: response
                .headers
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case("x-request-id"))
                .map(|(_, value)| value.clone()),
            body: String::from_utf8_lossy(&response.body).into_owned(),
        });
    }
    provider::decode(&response.body)
}

forest_sdk::export_module!(super::OpenAi);

pub fn manifest() -> Manifest {
    let access = AccessPolicy {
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
            name: Some("OpenAI Chat Completions".into()),
            description: Some(
                "Typed messages and native function tools; configured model and image capability"
                    .into(),
            ),
            ..Default::default()
        },
        module: "module.wasm".into(),
        lifecycle_error: <OpenAi as Module>::LifecycleError::as_schema(),
        configs: vec![
            ConfigDeclaration {
                key: SETTINGS.parse().unwrap(),
                schema: Settings::as_schema(),
                default: Settings::default().as_value(),
                access: access.clone(),
            },
            ConfigDeclaration {
                key: GROUP_OVERRIDES.parse().unwrap(),
                schema: BTreeMap::<i64, GroupOverride>::as_schema(),
                default: Value::Map(BTreeMap::new()),
                access,
            },
        ],
        provides: OpenAi::handlers().declarations(),
        uses: vec![],
        subscriptions: vec![],
    }
}
