package tron

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"

	"tron-tracker/net"
	"tron-tracker/tron/types"
)

const (
	accountPermissionUpdateContractType = "AccountPermissionUpdateContract"
	maxDisplayedPermissionKeys          = 5
	maxDisplayedActivePermissions       = 4
	maxPermissionFieldRunes             = 1800
)

type permissionKey struct {
	Address string
	Weight  int64
}

type permissionEntry struct {
	Name       string
	Threshold  int64
	Operations string
	Keys       []permissionKey
}

type permissionUpdateActivity struct {
	Height              uint
	Index               uint16
	TxID                string
	TargetAddress       string
	TargetLabel         string
	Owner               *permissionEntry
	Witness             *permissionEntry
	Actives             []permissionEntry
	OwnerKeyAbsent      bool
	OwnerKeyWeight      int64
	OwnerBelowThreshold bool
}

// ReportPermissionUpdate alerts when a watched high-value account succeeds in
// executing an AccountPermissionUpdateContract transaction.
func (m *ActivityMonitor) ReportPermissionUpdate(
	tx types.Transaction, info *types.TransactionInfo, height uint, index uint16,
) {
	if m == nil || !m.permissionUpdateEnabled {
		return
	}

	activities := m.detectPermissionUpdates(tx, info, height, index)
	for _, activity := range activities {
		msg := formatPermissionUpdateAlert(activity)
		webhook := m.securityWebhook
		m.enqueueAlert(func() {
			net.ReportOnChainMonitorPersonalMessageToSlack(webhook, msg)
		})
	}
}

func (m *ActivityMonitor) detectPermissionUpdates(
	tx types.Transaction, info *types.TransactionInfo, height uint, index uint16,
) []permissionUpdateActivity {
	if m == nil || !m.permissionUpdateEnabled || !isTransactionSucceeded(tx, info) {
		return nil
	}

	txID := ""
	if info != nil {
		txID = info.ID
	}
	if txID == "" {
		txID = tx.TxID
	}

	var activities []permissionUpdateActivity
	for _, contract := range tx.RawData.Contract {
		if contract.Type != accountPermissionUpdateContractType {
			continue
		}

		rawOwner, _ := contract.Parameter.Value["owner_address"].(string)
		ownerAddr, ok := decodeTRONAddress(rawOwner)
		if !ok {
			continue
		}

		label, watched := m.lookupPermissionWatchTarget(ownerAddr)
		if !watched {
			continue
		}

		owner := parsePermissionEntry(contract.Parameter.Value["owner"])
		witness := parsePermissionEntry(contract.Parameter.Value["witness"])
		actives := parsePermissionEntries(contract.Parameter.Value["actives"])
		ownerAbsent, ownerWeight, ownerBelowThreshold := inspectOwnerControl(ownerAddr, owner)

		activities = append(activities, permissionUpdateActivity{
			Height:              height,
			Index:               index,
			TxID:                txID,
			TargetAddress:       ownerAddr,
			TargetLabel:         label,
			Owner:               owner,
			Witness:             witness,
			Actives:             actives,
			OwnerKeyAbsent:      ownerAbsent,
			OwnerKeyWeight:      ownerWeight,
			OwnerBelowThreshold: ownerBelowThreshold,
		})
	}
	return activities
}

func (m *ActivityMonitor) lookupPermissionWatchTarget(addr string) (string, bool) {
	if label, ok := m.permissionExplicitTargets[addr]; ok {
		return label, true
	}
	if m.permissionWatchExchanges && m.exchangeLookup != nil {
		if label, ok := m.exchangeLookup(addr); ok {
			return label, true
		}
	}
	if label, ok := m.permissionDerivedTargets[addr]; ok {
		return label, true
	}
	return "", false
}

func parsePermissionEntry(raw interface{}) *permissionEntry {
	obj, ok := raw.(map[string]interface{})
	if !ok || len(obj) == 0 {
		return nil
	}

	entry := &permissionEntry{
		Name:       strings.TrimSpace(stringValue(obj["permission_name"])),
		Threshold:  parseJSONInt64(obj["threshold"]),
		Operations: strings.TrimSpace(stringValue(obj["operations"])),
	}

	if rawKeys, ok := obj["keys"].([]interface{}); ok {
		entry.Keys = make([]permissionKey, 0, len(rawKeys))
		for _, item := range rawKeys {
			keyMap, ok := item.(map[string]interface{})
			if !ok {
				continue
			}
			rawAddr := strings.TrimSpace(stringValue(keyMap["address"]))
			addr := rawAddr
			if decoded, valid := decodeTRONAddress(rawAddr); valid {
				addr = decoded
			}
			if addr == "" {
				continue
			}
			entry.Keys = append(entry.Keys, permissionKey{
				Address: addr,
				Weight:  parseJSONInt64(keyMap["weight"]),
			})
		}
	}

	return entry
}

func parsePermissionEntries(raw interface{}) []permissionEntry {
	items, ok := raw.([]interface{})
	if !ok || len(items) == 0 {
		return nil
	}

	entries := make([]permissionEntry, 0, len(items))
	for _, item := range items {
		if entry := parsePermissionEntry(item); entry != nil {
			entries = append(entries, *entry)
		}
	}
	return entries
}

// inspectOwnerControl checks whether ownerAddr holds unilateral control in the
// new owner permission set. Because AccountPermissionUpdateContract carries the
// resulting state without the prior state, absence or sub-threshold weight is
// reported as a property of the resulting owner permission.
func inspectOwnerControl(ownerAddr string, owner *permissionEntry) (absent bool, weight int64, belowThreshold bool) {
	if owner == nil || len(owner.Keys) == 0 {
		return false, 0, false
	}
	for _, key := range owner.Keys {
		if key.Address == ownerAddr && key.Weight > 0 {
			return false, key.Weight, owner.Threshold > 0 && key.Weight < owner.Threshold
		}
	}
	return true, 0, false
}

func stringValue(v interface{}) string {
	s, _ := v.(string)
	return s
}

func parseJSONInt64(v interface{}) int64 {
	switch n := v.(type) {
	case float64:
		if math.IsNaN(n) {
			return 0
		}
		if n >= float64(math.MaxInt64) {
			return math.MaxInt64
		}
		if n <= float64(math.MinInt64) {
			return math.MinInt64
		}
		return int64(n)
	case int64:
		return n
	case int:
		return int64(n)
	case json.Number:
		if parsed, err := n.Int64(); err == nil {
			return parsed
		}
		if f, err := n.Float64(); err == nil {
			return parseJSONInt64(f)
		}
	case string:
		if parsed, err := strconv.ParseInt(strings.TrimSpace(n), 10, 64); err == nil {
			return parsed
		}
	}
	return 0
}

func formatPermissionUpdateAlert(activity permissionUpdateActivity) net.SlackMessage {
	fields := []activityField{
		{Label: "Target Address", Value: "`" + sanitizeSlackCode(activity.TargetAddress) + "`"},
		{Label: "Label", Value: escapeSlackMrkdwn(activity.TargetLabel)},
		{Label: "Block / Index", Value: fmt.Sprintf("`%d / %d`", activity.Height, activity.Index)},
	}

	if activity.Owner != nil {
		ownerSummary := formatPermissionEntrySummary(*activity.Owner, maxDisplayedPermissionKeys)
		switch {
		case activity.OwnerKeyAbsent:
			ownerSummary += "\n:warning: *Owner address absent from new owner keys*"
		case activity.OwnerBelowThreshold:
			ownerSummary += fmt.Sprintf("\n:warning: *Owner key weight (`%d`) below threshold (`%d`)*",
				activity.OwnerKeyWeight, activity.Owner.Threshold)
		}
		fields = append(fields, activityField{
			Label: "Owner Permission",
			Value: truncateRunes(ownerSummary, maxPermissionFieldRunes),
		})
	}

	if activity.Witness != nil {
		fields = append(fields, activityField{
			Label: "Witness Permission",
			Value: truncateRunes(formatPermissionEntrySummary(*activity.Witness, maxDisplayedPermissionKeys), maxPermissionFieldRunes),
		})
	}

	if len(activity.Actives) > 0 {
		fields = append(fields, activityField{
			Label: fmt.Sprintf("Active Permissions (%d)", len(activity.Actives)),
			Value: truncateRunes(formatActivePermissionsSummary(activity.Actives), maxPermissionFieldRunes),
		})
	}

	ctx := contextElements(activity.TxID, "")
	if activity.TargetAddress != "" {
		ctx = append(ctx, mrkdwnText(formatTronAddressURL(activity.TargetAddress, "Account")))
	}

	return net.SlackMessage{
		Text: fmt.Sprintf("TRON account permission update detected: %s (%s) tx=%s",
			activity.TargetAddress, escapeSlackMrkdwn(activity.TargetLabel), activity.TxID),
		Blocks: alertBlocks(
			"TRON Account Permission Update Alert",
			slackFields(fields),
			ctx,
		),
	}
}

func formatPermissionEntrySummary(entry permissionEntry, maxKeys int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "threshold=`%d`, keys=`%d`", entry.Threshold, len(entry.Keys))
	if len(entry.Keys) == 0 {
		return b.String()
	}

	limit := len(entry.Keys)
	if limit > maxKeys {
		limit = maxKeys
	}
	parts := make([]string, 0, limit+1)
	for i := 0; i < limit; i++ {
		parts = append(parts, fmt.Sprintf("`%s`(%d)", sanitizeSlackCode(entry.Keys[i].Address), entry.Keys[i].Weight))
	}
	if len(entry.Keys) > limit {
		parts = append(parts, fmt.Sprintf("+%d more", len(entry.Keys)-limit))
	}
	b.WriteString(": ")
	b.WriteString(strings.Join(parts, ", "))
	return b.String()
}

func formatActivePermissionsSummary(actives []permissionEntry) string {
	limit := len(actives)
	if limit > maxDisplayedActivePermissions {
		limit = maxDisplayedActivePermissions
	}
	lines := make([]string, 0, limit+1)
	for i := 0; i < limit; i++ {
		name := sanitizeSlackCode(actives[i].Name)
		if name == "" {
			name = fmt.Sprintf("active#%d", i)
		}
		lines = append(lines, fmt.Sprintf("• `%s`: %s", name, formatPermissionEntrySummary(actives[i], 3)))
	}
	if len(actives) > limit {
		lines = append(lines, fmt.Sprintf("• +%d more active permission(s)", len(actives)-limit))
	}
	return strings.Join(lines, "\n")
}
