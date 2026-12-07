package common

import (
	"encoding/hex"
	"regexp"
	"strings"

	"github.com/btcsuite/btcd/btcutil/base58"
)

func EncodeToBase58(addrInHex string) string {
	addressBytes, _ := hex.DecodeString(addrInHex)
	if len(addressBytes) == 21 {
		return base58.CheckEncode(addressBytes[1:], 0x41)
	}
	return base58.CheckEncode(addressBytes, 0x41)
}

var (
	// parenAnnotationRe strips parenthetical annotations such as "(old 2)",
	// "(Bitmax)", or "(BVOX)" that split a single exchange across multiple names.
	parenAnnotationRe = regexp.MustCompile(`\s*\([^)]*\)`)

	// trimRoleRules strips wallet/service role descriptors only when preceded by a
	// separator and terminated at a word boundary, preventing partial-word mangling
	// (e.g., "-Hotbit") while remaining case-insensitive.
	trimRoleRules = regexp.MustCompile(`(?i)(?:[.:\s-]+(?:` +
		// exchange/wallet types
		`Global|Reserves?|Exchange|Deposit(?:AndWithdraw(?:al)?)?|Withdraw(?:al)?s?|` +
		`Wallet|Hot|Cold|Warm|Vault(?:ColdWallet|HotWallet|Operator)?|Operator|Gas|` +
		// function/service descriptors
		`Cross-chain|Bridge|Funder|Marketing|Autobot|Earn|DeFi|Router|Marketplace|Protection\s+Fund|Alpha|` +
		// roles/identifiers
		`SR|Partner|Service|Provider|Batch|Sender|Multisig|Issuer|Treasury|` +
		// resource related
		`Energy|Rent|Bank|Fee` +
		`)\d*\b|(?:\s+|:\s*)\d+\b|[.:\s-]+$)`)

	upayPrefixRe       = regexp.MustCompile(`(?i)^upay(?:$|[.:\s-])`)
	westWalletPrefixRe = regexp.MustCompile(`(?i)^west\s*wallet(?:$|[.:\s-])`)
	gasFreePrefixRe    = regexp.MustCompile(`(?i)^gasfree(?:$|[.:\s-])`)
	nExchangePrefixRe  = regexp.MustCompile(`(?i)^n\.exchange(?:$|[.:\s-])`)
)

// exchangeAliases maps known brand rebrands, punctuation variants, and domain
// aliases (all lowercased keys) to their canonical exchange name.
// Note: regional US entities (e.g. "Binance US", "FTX US") are intentionally kept
// distinct from their global counterparts.
var exchangeAliases = map[string]string{
	"mxc":                  "MEXC",
	"mexc":                 "MEXC",
	"huobi":                "HTX",
	"htx":                  "HTX",
	"okx":                  "Okex",
	"okex":                 "Okex",
	"001k bot":             "001k.bot",
	"001k.bot":             "001k.bot",
	"exmo.com":             "EXMO",
	"exmo":                 "EXMO",
	"west":                 "WestWallet",
	"west wallet":          "WestWallet",
	"westwallet":           "WestWallet",
	"ainft":                "B.AI",
	"b.ai":                 "B.AI",
	"sher888":              "VIR8",
	"vir8":                 "VIR8",
	"ftx.us":               "FTX US",
	"ftx us":               "FTX US",
	"binance.us":           "Binance US",
	"binance us":           "Binance US",
	"tronluckyandwithdraw": "TronLucky",
	"n.exchange":           "n.exchange",
}

func TrimExchangeName(name string) string {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return ""
	}
	lower := strings.ToLower(trimmed)
	if canon, ok := exchangeAliases[lower]; ok {
		return canon
	}
	if strings.Contains(lower, "bitpie") {
		return "Bitpie"
	}
	if strings.Contains(lower, "okx") || strings.Contains(lower, "okex") {
		return "Okex"
	}
	if upayPrefixRe.MatchString(trimmed) {
		return "UPay"
	}
	if westWalletPrefixRe.MatchString(trimmed) {
		return "WestWallet"
	}
	if gasFreePrefixRe.MatchString(trimmed) {
		return "GasFree"
	}
	if nExchangePrefixRe.MatchString(trimmed) {
		return "n.exchange"
	}

	cleaned := strings.TrimSpace(parenAnnotationRe.ReplaceAllString(trimmed, ""))
	for {
		next := strings.Trim(trimRoleRules.ReplaceAllString(cleaned, ""), " .:-")
		if next == cleaned {
			break
		}
		cleaned = next
	}
	if cleaned == "" {
		return ""
	}
	if canon, ok := exchangeAliases[strings.ToLower(cleaned)]; ok {
		return canon
	}
	return cleaned
}

func IsValidExchangeName(name string) bool {
	return TrimExchangeName(name) != ""
}

func IsSameExchange(name1, name2 string) bool {
	t1 := TrimExchangeName(name1)
	t2 := TrimExchangeName(name2)
	if t1 == "" || t2 == "" {
		return false
	}
	return strings.EqualFold(t1, t2)
}
