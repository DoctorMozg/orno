//! Worktree, merge, and workspace-lookup host-call dispatch.

use std::path::PathBuf;
use std::sync::Arc;

use serde_json::json;
use tracing::instrument::WithSubscriber;

use crate::error::NodeError;
use crate::events::NodeFailure;
use crate::node::worktree::CreateError;
use crate::node::{MergeBranch, MergeNodeRequest, NodeExecutor, NodeRequest, WorktreeNodeRequest};
use crate::script::HostCall;

use super::super::tape::CallUsage;
use super::{CallEnv, CallOutput};

impl CallEnv {
    pub(super) async fn run_merge(
        &self,
        call: &HostCall,
        node_id: &str,
        exec: &Arc<dyn NodeExecutor>,
    ) -> CallOutput {
        let request = match self.merge_request(call).await {
            Ok(request) => request,
            Err(failure) => return CallOutput::rejected(failure),
        };
        match exec
            .execute(&self.run_id, node_id, NodeRequest::Merge(Box::new(request)))
            .await
        {
            Ok(resp) => CallOutput {
                failure: None,
                js: Ok(resp.output),
                usage: CallUsage::default(),
                cutoff_publication: None,
            },
            Err(err) => CallOutput::rejected(Self::executor_failure(&err)),
        }
    }

    /// The merge request, with the verify command resolved and every branch
    /// checked against the worktrees this run created.
    async fn merge_request(&self, call: &HostCall) -> Result<MergeNodeRequest, NodeFailure> {
        let verify = match call.payload["verify"].as_str() {
            Some(name) => Some(self.shell_request(name, &json!({}), None).await?.0),
            None => None,
        };
        let mut branches = Vec::new();
        for entry in call.payload["branches"].as_array().into_iter().flatten() {
            let name = entry["name"].as_str().unwrap_or_default();
            let path = entry["path"].as_str().unwrap_or_default();
            branches.push(MergeBranch {
                name: name.to_string(),
                dir: self.locate_workspace(call, name, path).await?,
                base_sha: entry["base_sha"].as_str().unwrap_or_default().to_string(),
            });
        }
        Ok(MergeNodeRequest {
            into: call.payload["into"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
            branches,
            verify,
            message: call.payload["message"].as_str().map(str::to_string),
        })
    }

    pub(super) async fn run_worktree(
        &self,
        call: &HostCall,
        node_id: &str,
        exec: &Arc<dyn NodeExecutor>,
    ) -> CallOutput {
        let request = NodeRequest::Worktree(WorktreeNodeRequest {
            name: call.payload["name"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
            base: call.payload["base"].as_str().unwrap_or("HEAD").to_string(),
        });
        match exec.execute(&self.run_id, node_id, request).await {
            Ok(resp) => CallOutput {
                failure: None,
                js: Ok(resp.output),
                usage: CallUsage::default(),
                cutoff_publication: None,
            },
            Err(NodeError::Execution { source, .. })
                if matches!(
                    source.downcast_ref::<CreateError>(),
                    Some(CreateError::PrivacyBlocked)
                ) =>
            {
                CallOutput::rejected(NodeFailure::PrivacyBlocked)
            },
            Err(err) => CallOutput::rejected(Self::executor_failure(&err)),
        }
    }

    /// The worktree directory a call is bound to, checked against what this
    /// run created. Replay never gets here: a recorded answer needs no disk.
    pub(super) async fn workspace_of(
        &self,
        call: &HostCall,
    ) -> Result<Option<PathBuf>, NodeFailure> {
        let workspace = &call.payload["workspace"];
        if workspace.is_null() {
            return Ok(None);
        }
        let name = workspace["name"].as_str().unwrap_or_default();
        let path = workspace["path"].as_str().unwrap_or_default();
        self.locate_workspace(call, name, path).await.map(Some)
    }

    #[tracing::instrument(
        target = "orno_core::execution::script_run::call",
        level = "debug",
        skip_all,
        fields(pipeline.run_id = %self.run_id)
    )]
    async fn locate_workspace(
        &self,
        call: &HostCall,
        name: &str,
        path: &str,
    ) -> Result<PathBuf, NodeFailure> {
        let Some(provider) = self.registry.workspace_provider() else {
            let error = if self.guard.spec().git.is_some() {
                "`workspace` needs a registered workspace provider"
            } else {
                "`workspace` needs a `git` block in the spec and a registered workspace provider"
            };
            return Err(NodeFailure::ExecutorError {
                error: error.to_string(),
            });
        };
        let lookup = provider.locate(&self.run_id, name, path);
        let result = if self.guard.policy(call).pii.is_some() || !self.guard.redactor().is_noop() {
            lookup.with_subscriber(tracing::Dispatch::none()).await
        } else {
            lookup.await
        };
        result.map_err(|err| Self::executor_failure(&err))
    }
}
