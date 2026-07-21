-- Week 8: human approval in Slack.

-- The feature flag a deploy is behind, if any (from the deploy payload).
-- "Turn off flag" is offered only when it is set.
ALTER TABLE watches ADD COLUMN flag text;

-- A human's decision on a paused canary. Any replica that receives the Slack
-- click records it here (only while the watch is awaiting approval and
-- undecided, so a double click decides once); the watch's owner then acts
-- on it through the outbox. Cleared when the watch resumes watching.
ALTER TABLE watches ADD COLUMN decision text
    CHECK (decision IN ('rollback', 'flag_off', 'resume'));
ALTER TABLE watches ADD COLUMN decided_by text;
ALTER TABLE watches ADD COLUMN decision_key text;  -- idempotency key of the action it causes

-- Where the verdict message was posted, so replies go in its thread.
ALTER TABLE watches ADD COLUMN slack_channel text;
ALTER TABLE watches ADD COLUMN slack_ts text;
