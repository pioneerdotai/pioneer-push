-- Extend the original all-events selection. Keep opt-outs and custom subsets.
UPDATE push_device
SET kinds = kinds || '["message.mentioned"]'::jsonb, revision = revision + 1
WHERE state <> 'revoked'
  AND kinds @> '["approval.requested","input.requested","turn.completed","turn.failed",
                "task.completed","task.failed","task.review_requested","workflow.completed",
                "workflow.failed","invitation.received"]'::jsonb
  AND NOT (kinds ? 'message.mentioned');
