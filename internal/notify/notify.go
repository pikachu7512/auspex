// Package notify renders Auspex's Slack messages: the verdict message with
// its Roll back / Turn off flag / Resume buttons, and the replies in its
// thread. Rendering is pure; sending goes through the outbox (package
// executor) and the Slack client (package slackbot).
package notify

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/slack-go/slack"

	"auspex/internal/agent"
)

// Button action IDs. The button's value is the watch ID.
const (
	ActionRollback = "auspex_rollback"
	ActionFlagOff  = "auspex_flag_off"
	ActionResume   = "auspex_resume"
)

// Decision names a button stands for (the watches.decision values).
var Decisions = map[string]string{
	ActionRollback: "rollback",
	ActionFlagOff:  "flag_off",
	ActionResume:   "resume",
}

// ActionsBlockID marks the block holding the buttons, so a click handler can
// remove them once a decision is made.
const ActionsBlockID = "auspex_decision"

// Watch is what a message says about the deploy.
type Watch struct {
	ID          int64
	Service     string
	PR          *int
	Repo        string // owner/name, for PR links; optional
	CanaryHash  string
	StableHash  string
	Flag        string // feature flag; empty = no "Turn off flag" button
	PauseReason string
}

// Verdict renders the message posted when a watch is awaiting approval.
func Verdict(w Watch, v agent.Verdict) (text string, blocks json.RawMessage) {
	text = fmt.Sprintf("Auspex paused the %s canary (%s): %s", w.Service, prText(w), label(v.Verdict))

	var b []slack.Block
	b = append(b, slack.NewHeaderBlock(plain(fmt.Sprintf("⏸ Auspex paused the %s canary", w.Service))))

	facts := fmt.Sprintf("*Deploy:* %s · canary `%s` vs stable `%s`", prLink(w), w.CanaryHash, w.StableHash)
	if w.PauseReason != "" {
		facts += "\n*Why paused:* " + w.PauseReason
	}
	b = append(b, section(facts))

	head := fmt.Sprintf("*Verdict:* %s", label(v.Verdict))
	if v.Confidence != "" {
		head += fmt.Sprintf(" (%s confidence)", v.Confidence)
	}
	if v.SuggestedAction != "" {
		head += " · *Suggested:* " + strings.ReplaceAll(v.SuggestedAction, "_", " ")
	}
	if v.Cause != nil && v.Cause.PR > 0 {
		cause := fmt.Sprintf("PR #%d", v.Cause.PR)
		if v.Cause.File != "" {
			cause += " `" + v.Cause.File
			if v.Cause.Line > 0 {
				cause += ":" + strconv.Itoa(v.Cause.Line)
			}
			cause += "`"
		}
		head += "\n*Likely cause:* " + cause
	}
	if v.Summary != "" {
		head += "\n" + v.Summary
	}
	b = append(b, section(head))

	if len(v.Evidence) > 0 {
		var ev strings.Builder
		ev.WriteString("*Evidence*")
		for i, e := range v.Evidence {
			if i == 6 {
				fmt.Fprintf(&ev, "\n…and %d more", len(v.Evidence)-i)
				break
			}
			fmt.Fprintf(&ev, "\n• %s _(%s)_", e.Claim, e.Source)
		}
		b = append(b, section(ev.String()))
	}

	who := "statistics only, no AI explanation"
	if v.Model != "" {
		who = fmt.Sprintf("%s · %d tool calls · $%.4f", v.Model, v.ToolCalls, v.CostUSD)
	}
	b = append(b, slack.NewContextBlock("", mrkdwn(fmt.Sprintf("%s · watch %d · the rollout stays paused until someone decides", who, w.ID))))

	id := strconv.FormatInt(w.ID, 10)
	rollback := slack.NewButtonBlockElement(ActionRollback, id, plain("Roll back"))
	rollback.Style = slack.StyleDanger
	rollback.Confirm = slack.NewConfirmationBlockObject(plain("Roll back?"),
		mrkdwn(fmt.Sprintf("Abort the %s rollout and send all traffic to the stable version.", w.Service)),
		plain("Roll back"), plain("Cancel"))
	buttons := []slack.BlockElement{rollback}
	if w.Flag != "" {
		flag := slack.NewButtonBlockElement(ActionFlagOff, id, plain("Turn off flag "+w.Flag))
		flag.Confirm = slack.NewConfirmationBlockObject(plain("Turn off the flag?"),
			mrkdwn(fmt.Sprintf("Set `%s` to off in flagd. The rollout stays paused.", w.Flag)),
			plain("Turn off"), plain("Cancel"))
		buttons = append(buttons, flag)
	}
	resume := slack.NewButtonBlockElement(ActionResume, id, plain("Resume"))
	resume.Confirm = slack.NewConfirmationBlockObject(plain("Resume the rollout?"),
		mrkdwn("The canary goes on to more traffic, and Auspex keeps watching it."),
		plain("Resume"), plain("Cancel"))
	buttons = append(buttons, resume)
	b = append(b, slack.NewActionBlock(ActionsBlockID, buttons...))

	return text, mustJSON(b)
}

// Done renders the thread reply after a decision was carried out.
func Done(decision, user, flag, service string) string {
	who := "<@" + user + ">"
	switch decision {
	case "rollback":
		return fmt.Sprintf("✅ Rolled back: %s is on its stable version again (approved by %s).", service, who)
	case "flag_off":
		return fmt.Sprintf("✅ Flag `%s` is off (approved by %s). The rollout stays paused: roll back or resume when ready.", flag, who)
	case "resume":
		return fmt.Sprintf("▶️ Rollout resumed by %s. Auspex keeps watching the canary.", who)
	}
	return fmt.Sprintf("Decision %q carried out (by %s).", decision, who)
}

// Chosen is the line that replaces the buttons once a decision is recorded.
func Chosen(decision, user string) string {
	what := map[string]string{"rollback": "Roll back", "flag_off": "Turn off flag", "resume": "Resume"}[decision]
	return fmt.Sprintf("*%s* chosen by <@%s>. Auspex is carrying it out…", what, user)
}

// Issue renders the Linear bug filed after a rollback or flag-off.
func Issue(w Watch, v *agent.Verdict, decision, user string) (title, description string) {
	what := map[string]string{"rollback": "rolled back", "flag_off": "flag turned off"}[decision]
	title = fmt.Sprintf("%s canary %s: %s", w.Service, what, prText(w))
	var d strings.Builder
	fmt.Fprintf(&d, "Auspex paused the **%s** canary (`%s`, stable `%s`) and a human chose **%s** in Slack (Slack user %s).\n\n",
		w.Service, w.CanaryHash, w.StableHash, decision, user)
	fmt.Fprintf(&d, "- Deploy: %s\n- Why paused: %s\n- Auspex watch: %d\n", prMarkdown(w), w.PauseReason, w.ID)
	if w.Flag != "" {
		fmt.Fprintf(&d, "- Flag: `%s`\n", w.Flag)
	}
	if v != nil {
		fmt.Fprintf(&d, "\n## Verdict: %s (%s confidence)\n\n%s\n", label(v.Verdict), v.Confidence, v.Summary)
		if v.Cause != nil && v.Cause.File != "" {
			fmt.Fprintf(&d, "\nLikely cause: PR #%d `%s`", v.Cause.PR, v.Cause.File)
			if v.Cause.Line > 0 {
				fmt.Fprintf(&d, " line %d", v.Cause.Line)
			}
			d.WriteString("\n")
		}
		if len(v.Evidence) > 0 {
			d.WriteString("\n## Evidence\n\n")
			for _, e := range v.Evidence {
				fmt.Fprintf(&d, "- %s (%s)\n", e.Claim, e.Source)
			}
		}
	}
	return title, d.String()
}

func label(verdict string) string {
	switch verdict {
	case agent.BadDeploy:
		return "bad deploy"
	case agent.NotThisDeploy:
		return "not this deploy"
	case agent.Inconclusive:
		return "inconclusive"
	}
	return verdict
}

func prText(w Watch) string {
	if w.PR == nil {
		return "no PR"
	}
	return fmt.Sprintf("PR #%d", *w.PR)
}

func prLink(w Watch) string {
	if w.PR != nil && w.Repo != "" {
		return fmt.Sprintf("<https://github.com/%s/pull/%d|PR #%d>", w.Repo, *w.PR, *w.PR)
	}
	return prText(w)
}

func prMarkdown(w Watch) string {
	if w.PR != nil && w.Repo != "" {
		return fmt.Sprintf("[PR #%d](https://github.com/%s/pull/%d)", *w.PR, w.Repo, *w.PR)
	}
	return prText(w)
}

// section is a mrkdwn section; Slack caps section text at 3000 characters.
func section(s string) *slack.SectionBlock {
	if len(s) > 2900 {
		s = s[:2900] + " …"
	}
	return slack.NewSectionBlock(mrkdwn(s), nil, nil)
}

func plain(s string) *slack.TextBlockObject {
	if len(s) > 75 { // button and header limits
		s = s[:72] + "…"
	}
	return slack.NewTextBlockObject(slack.PlainTextType, s, true, false)
}

func mrkdwn(s string) *slack.TextBlockObject {
	return slack.NewTextBlockObject(slack.MarkdownType, s, false, false)
}

func mustJSON(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}
