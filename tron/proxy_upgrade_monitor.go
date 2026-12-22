package tron

import (
	"fmt"
	"strings"

	"tron-tracker/net"
	"tron-tracker/tron/types"
)

const (
	// EIP-1967 standard proxy events (lowercase Keccak-256 without 0x)
	topicEIP1967Upgraded       = "bc7cd75a20ee27fd9adebab32041f755214dbc6bffa90cc0225b39da2e5c2d3b" // Upgraded(address)
	topicEIP1967AdminChanged   = "7e644d79422f17c01e4894b5f4f588d331ebfa28653d42ae832dc59e38c9798f" // AdminChanged(address,address)
	topicEIP1967BeaconUpgraded = "1cf3b03a6cf19fa2baba4df148e9dcabedea7f8a5c07840e207e5c089be95d3e" // BeaconUpgraded(address)

	// Compound / JustLend (Unitroller & CErc20Delegator)
	topicNewImplementation        = "d604de94d45953f9138079ec1b82d533cb2160c906d1076d1f7ed54befbca97a" // NewImplementation(address,address)
	topicNewPendingImplementation = "e945ccee5d701fc83f9b8aa8ca94ea4219ec1fcbd4f4cab4f0ea57c5c3e1d815" // NewPendingImplementation(address,address)
	topicNewAdmin                 = "f9ffabca9c8276e99321725bcb43fb076a6c66a54b7f21c4e8146d8519b417dc" // NewAdmin(address,address)
	topicNewPendingAdmin          = "ca4f2f25d0898edd99413412fb94012f9e54ec8142f9b093e7720646a95b16a9" // NewPendingAdmin(address,address)

	// USDT (TetherToken)
	topicDeprecate = "cc358699805e9a8b7f77b522628c7cb9abd07d9efb86b6fb616af1609036a99e" // Deprecate(address)

	// ZeppelinOS / TUSD (OwnedUpgradeabilityProxy)
	topicProxyOwnershipTransferred = "5a3e66efaa1e445ebd894728a69d6959842ea1e97bd79b892797106e270efcd9" // ProxyOwnershipTransferred(address,address)

	// BTTC (Polygon UpgradableProxy: parameters are (_new, _old))
	topicProxyUpdated     = "d32d24edea94f55e932d9a008afc425a8561462d1b1f57bc6e508e9a6b9509e1" // ProxyUpdated(address,address)
	topicProxyOwnerUpdate = "dbe5fd65bcdbae152f24ab660ea68e72b4d4705b57b16e0caae994e214680ee2" // ProxyOwnerUpdate(address,address)
	topicOwnerUpdate      = "343765429aea5a34b3ff6a3785a98a5abb2597aca87bfbb58632c173d585373a" // OwnerUpdate(address,address)

	tronZeroAddress           = "T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb"
	maxProxyDetailSectionSize = 2800
)

type proxyEventKind uint8

const (
	proxyEventSingleAddress proxyEventKind = iota + 1
	proxyEventOldNewPair
	proxyEventNewOldPair
)

type proxyEventSpec struct {
	Name        string
	Kind        proxyEventKind
	OldLabel    string
	NewLabel    string
	SkipZeroNew bool
}

type proxyUpgradeEvent struct {
	ProxyAddress string
	ProxyLabel   string
	EventName    string
	OldLabel     string
	OldAddress   string
	NewLabel     string
	NewAddress   string
}

type proxyUpgradeActivity struct {
	Height uint
	Index  uint16
	TxID   string
	Events []proxyUpgradeEvent
}

// ReportProxyUpgrades inspects logs of a succeeded transaction for proxy
// upgrade/admin-change events emitted by watched contracts and sends a
// consolidated Slack alert with a personal mention.
func (m *ActivityMonitor) ReportProxyUpgrades(
	tx types.Transaction, info *types.TransactionInfo, height uint, index uint16,
) {
	if m == nil || !m.proxyUpgradeEnabled {
		return
	}

	activity, ok := m.detectProxyUpgrades(tx, info, height, index)
	if !ok {
		return
	}

	msg := formatProxyUpgradeAlert(activity)
	webhook := m.securityWebhook
	m.enqueueAlert(func() {
		net.ReportOnChainMonitorPersonalMessageToSlack(webhook, msg)
	})
}

func (m *ActivityMonitor) detectProxyUpgrades(
	tx types.Transaction, info *types.TransactionInfo, height uint, index uint16,
) (proxyUpgradeActivity, bool) {
	if m == nil || !m.proxyUpgradeEnabled || len(m.proxyWatchByHex) == 0 ||
		!isTransactionSucceeded(tx, info) || len(info.Logs) == 0 {
		return proxyUpgradeActivity{}, false
	}

	txID := info.ID
	if txID == "" {
		txID = tx.TxID
	}

	var events []proxyUpgradeEvent
	for _, lg := range info.Logs {
		if len(lg.Topics) == 0 {
			continue
		}

		spec, matched := lookupProxyEventSpec(normalizeHexNoPrefix(lg.Topics[0]))
		if !matched {
			continue
		}

		target, watched := m.proxyWatchByHex[normalizeHexNoPrefix(lg.Address)]
		if !watched {
			continue
		}

		event, ok := decodeProxyUpgradeEvent(spec, target, lg)
		if !ok {
			continue
		}
		events = append(events, event)
	}

	if len(events) == 0 {
		return proxyUpgradeActivity{}, false
	}

	return proxyUpgradeActivity{
		Height: height,
		Index:  index,
		TxID:   txID,
		Events: events,
	}, true
}

func lookupProxyEventSpec(topic0 string) (proxyEventSpec, bool) {
	switch topic0 {
	case topicEIP1967Upgraded:
		return proxyEventSpec{
			Name:     "Upgraded",
			Kind:     proxyEventSingleAddress,
			NewLabel: "New Implementation",
		}, true
	case topicEIP1967AdminChanged:
		return proxyEventSpec{
			Name:     "AdminChanged",
			Kind:     proxyEventOldNewPair,
			OldLabel: "Previous Admin",
			NewLabel: "New Admin",
		}, true
	case topicEIP1967BeaconUpgraded:
		return proxyEventSpec{
			Name:     "BeaconUpgraded",
			Kind:     proxyEventSingleAddress,
			NewLabel: "New Beacon",
		}, true
	case topicNewImplementation:
		return proxyEventSpec{
			Name:     "NewImplementation",
			Kind:     proxyEventOldNewPair,
			OldLabel: "Old Implementation",
			NewLabel: "New Implementation",
		}, true
	case topicNewPendingImplementation:
		return proxyEventSpec{
			Name:        "NewPendingImplementation",
			Kind:        proxyEventOldNewPair,
			OldLabel:    "Old Pending Implementation",
			NewLabel:    "New Pending Implementation",
			SkipZeroNew: true,
		}, true
	case topicNewAdmin:
		return proxyEventSpec{
			Name:     "NewAdmin",
			Kind:     proxyEventOldNewPair,
			OldLabel: "Old Admin",
			NewLabel: "New Admin",
		}, true
	case topicNewPendingAdmin:
		return proxyEventSpec{
			Name:        "NewPendingAdmin",
			Kind:        proxyEventOldNewPair,
			OldLabel:    "Old Pending Admin",
			NewLabel:    "New Pending Admin",
			SkipZeroNew: true,
		}, true
	case topicDeprecate:
		return proxyEventSpec{
			Name:     "Deprecate",
			Kind:     proxyEventSingleAddress,
			NewLabel: "Upgraded Address",
		}, true
	case topicProxyOwnershipTransferred:
		return proxyEventSpec{
			Name:     "ProxyOwnershipTransferred",
			Kind:     proxyEventOldNewPair,
			OldLabel: "Previous Owner",
			NewLabel: "New Owner",
		}, true
	case topicProxyUpdated:
		return proxyEventSpec{
			Name:     "ProxyUpdated",
			Kind:     proxyEventNewOldPair,
			OldLabel: "Old Implementation",
			NewLabel: "New Implementation",
		}, true
	case topicProxyOwnerUpdate:
		return proxyEventSpec{
			Name:     "ProxyOwnerUpdate",
			Kind:     proxyEventNewOldPair,
			OldLabel: "Old Owner",
			NewLabel: "New Owner",
		}, true
	case topicOwnerUpdate:
		return proxyEventSpec{
			Name:     "OwnerUpdate",
			Kind:     proxyEventNewOldPair,
			OldLabel: "Old Owner",
			NewLabel: "New Owner",
		}, true
	default:
		return proxyEventSpec{}, false
	}
}

func decodeProxyUpgradeEvent(spec proxyEventSpec, target watchedTarget, lg types.Log) (proxyUpgradeEvent, bool) {
	event := proxyUpgradeEvent{
		ProxyAddress: target.Address,
		ProxyLabel:   target.Label,
		EventName:    spec.Name,
		OldLabel:     spec.OldLabel,
		NewLabel:     spec.NewLabel,
	}

	switch spec.Kind {
	case proxyEventSingleAddress:
		addr, ok := decodeSingleLogAddress(lg)
		if !ok {
			addr = "unknown"
		}
		event.NewAddress = addr
		return event, true

	case proxyEventOldNewPair:
		first, second, ok := decodeTwoLogAddresses(lg)
		if !ok {
			event.OldAddress = "unknown"
			event.NewAddress = "unknown"
			return event, true
		}
		if spec.SkipZeroNew && second == tronZeroAddress {
			return proxyUpgradeEvent{}, false
		}
		event.OldAddress = first
		event.NewAddress = second
		return event, true

	case proxyEventNewOldPair:
		first, second, ok := decodeTwoLogAddresses(lg)
		if !ok {
			event.OldAddress = "unknown"
			event.NewAddress = "unknown"
			return event, true
		}
		if spec.SkipZeroNew && first == tronZeroAddress {
			return proxyUpgradeEvent{}, false
		}
		event.NewAddress = first
		event.OldAddress = second
		return event, true

	default:
		return proxyUpgradeEvent{}, false
	}
}

func decodeSingleLogAddress(lg types.Log) (string, bool) {
	switch len(lg.Topics) {
	case 2:
		return decodeABIAddressWord(lg.Topics[1])
	case 1:
		data := normalizeHexNoPrefix(lg.Data)
		if len(data) == 64 {
			return decodeABIAddressWord(data)
		}
	}
	return "", false
}

func decodeTwoLogAddresses(lg types.Log) (first, second string, ok bool) {
	data := normalizeHexNoPrefix(lg.Data)
	switch len(lg.Topics) {
	case 3:
		a, ok1 := decodeABIAddressWord(lg.Topics[1])
		b, ok2 := decodeABIAddressWord(lg.Topics[2])
		if ok1 && ok2 {
			return a, b, true
		}
	case 2:
		if len(data) == 64 {
			a, ok1 := decodeABIAddressWord(lg.Topics[1])
			b, ok2 := decodeABIAddressWord(data)
			if ok1 && ok2 {
				return a, b, true
			}
		}
	case 1:
		if len(data) == 128 {
			a, ok1 := decodeABIAddressWord(data[:64])
			b, ok2 := decodeABIAddressWord(data[64:128])
			if ok1 && ok2 {
				return a, b, true
			}
		}
	}
	return "", "", false
}

func formatProxyUpgradeAlert(activity proxyUpgradeActivity) net.SlackMessage {
	if len(activity.Events) == 0 {
		return net.SlackMessage{}
	}

	if len(activity.Events) == 1 {
		ev := activity.Events[0]
		label := escapeSlackMrkdwn(ev.ProxyLabel)
		fields := []activityField{
			{Label: "Proxy Contract", Value: "`" + ev.ProxyAddress + "`"},
			{Label: "Label", Value: label},
			{Label: "Event", Value: "`" + ev.EventName + "`"},
			{Label: "Block / Index", Value: fmt.Sprintf("`%d / %d`", activity.Height, activity.Index)},
		}
		if ev.OldAddress != "" {
			fields = append(fields, activityField{
				Label: ev.OldLabel,
				Value: "`" + ev.OldAddress + "`",
			})
		}
		fields = append(fields, activityField{
			Label: ev.NewLabel,
			Value: "`" + ev.NewAddress + "`",
		})

		ctx := contextElements(activity.TxID, "")
		if ev.ProxyAddress != "" {
			ctx = append(ctx, mrkdwnText(formatTronAddressURL(ev.ProxyAddress, "Proxy")))
		}

		return net.SlackMessage{
			Text: fmt.Sprintf("TRON proxy upgrade detected: %s (%s) %s -> %s tx=%s",
				ev.ProxyAddress, label, ev.EventName, ev.NewAddress, activity.TxID),
			Blocks: alertBlocks(
				"TRON Proxy Upgrade Alert",
				slackFields(fields),
				ctx,
			),
		}
	}

	summaryFields := []activityField{
		{Label: "Matched Events", Value: fmt.Sprintf("`%d`", len(activity.Events))},
		{Label: "Block / Index", Value: fmt.Sprintf("`%d / %d`", activity.Height, activity.Index)},
	}
	detailText := formatMultiProxyUpgradeDetails(activity.Events, maxProxyDetailSectionSize)

	blocks := []net.SlackBlock{
		headerBlock("TRON Proxy Upgrade Alert"),
		sectionFieldsBlock(slackFields(summaryFields)...),
		sectionTextBlock(detailText),
	}
	if ctx := contextElements(activity.TxID, ""); len(ctx) > 0 {
		blocks = append(blocks, contextBlock(ctx...))
	}

	return net.SlackMessage{
		Text:   fmt.Sprintf("TRON proxy upgrade detected: %d events in tx=%s", len(activity.Events), activity.TxID),
		Blocks: blocks,
	}
}

func formatMultiProxyUpgradeDetails(events []proxyUpgradeEvent, maxRunes int) string {
	const footerReserve = 40
	var lines []string
	usedRunes := 0

	for i, ev := range events {
		label := escapeSlackMrkdwn(ev.ProxyLabel)
		var line string
		if ev.OldAddress != "" {
			line = fmt.Sprintf("%d. `%s` (%s) *%s*: `%s` -> `%s`",
				i+1, ev.ProxyAddress, label, ev.EventName, ev.OldAddress, ev.NewAddress)
		} else {
			line = fmt.Sprintf("%d. `%s` (%s) *%s*: `%s`",
				i+1, ev.ProxyAddress, label, ev.EventName, ev.NewAddress)
		}
		line = truncateRunes(line, maxRunes-footerReserve)
		lineRunes := len([]rune(line))
		sepRunes := 0
		if len(lines) > 0 {
			sepRunes = 1
		}
		remaining := len(events) - i
		if len(lines) > 0 && usedRunes+sepRunes+lineRunes+footerReserve > maxRunes {
			lines = append(lines, fmt.Sprintf("• +%d more event(s)", remaining))
			break
		}
		lines = append(lines, line)
		usedRunes += sepRunes + lineRunes
	}
	return strings.Join(lines, "\n")
}
