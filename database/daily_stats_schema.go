package database

import (
	"crypto/sha256"
	"fmt"
)

// FlushLockName returns the deterministic MySQL advisory lock name guarding
// daily statistics flush and compaction for a specific database namespace and date.
func FlushLockName(namespace, date string) string {
	hash := sha256.Sum256([]byte(namespace))
	return fmt.Sprintf("tracker-flush-%x-%s", hash[:16], date)
}

func rowFormatClause(compressed bool) string {
	if compressed {
		return " ROW_FORMAT=COMPRESSED KEY_BLOCK_SIZE=8"
	}
	return ""
}

// CompactFromStatsTableSQL builds the CREATE TABLE DDL for a compact
// from_stats_YYMMDD table with PRIMARY KEY (address), narrowed counters, and
// VARCHAR histogram columns while preserving all column names and utf8mb4_0900_ai_ci
// collation for 100% /q SQL compatibility.
func CompactFromStatsTableSQL(tableName string, compressed bool) string {
	return fmt.Sprintf("CREATE TABLE `%s` (\n"+
		"  `address` varchar(34) NOT NULL,\n"+
		"  `fee` bigint NOT NULL DEFAULT '0',\n"+
		"  `energy_total` bigint NOT NULL DEFAULT '0',\n"+
		"  `energy_fee` bigint NOT NULL DEFAULT '0',\n"+
		"  `energy_usage` bigint NOT NULL DEFAULT '0',\n"+
		"  `energy_origin_usage` bigint NOT NULL DEFAULT '0',\n"+
		"  `net_usage` bigint NOT NULL DEFAULT '0',\n"+
		"  `net_fee` bigint NOT NULL DEFAULT '0',\n"+
		"  `tx_total` int unsigned NOT NULL DEFAULT '0',\n"+
		"  `trx_total` int unsigned NOT NULL DEFAULT '0',\n"+
		"  `small_trx_total` int unsigned NOT NULL DEFAULT '0',\n"+
		"  `trc10_total` int unsigned NOT NULL DEFAULT '0',\n"+
		"  `trc20_total` int unsigned NOT NULL DEFAULT '0',\n"+
		"  `sc_total` int unsigned NOT NULL DEFAULT '0',\n"+
		"  `usdt_total` int unsigned NOT NULL DEFAULT '0',\n"+
		"  `small_usdt_total` int unsigned NOT NULL DEFAULT '0',\n"+
		"  `stake_total` int unsigned NOT NULL DEFAULT '0',\n"+
		"  `delegate_total` int unsigned NOT NULL DEFAULT '0',\n"+
		"  `vote_total` int unsigned NOT NULL DEFAULT '0',\n"+
		"  `multi_sig_total` int unsigned NOT NULL DEFAULT '0',\n"+
		"  `trx_stats` varchar(255) NOT NULL DEFAULT ',0',\n"+
		"  `usdt_stats` varchar(255) NOT NULL DEFAULT ',0',\n"+
		"  PRIMARY KEY (`address`)\n"+
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci%s",
		tableName, rowFormatClause(compressed))
}

// CompactToStatsTableSQL builds the CREATE TABLE DDL for a slim 8-column
// to_stats_YYMMDD table with PRIMARY KEY (address) and no secondary indexes.
func CompactToStatsTableSQL(tableName string) string {
	return fmt.Sprintf("CREATE TABLE `%s` (\n"+
		"  `address` varchar(34) NOT NULL,\n"+
		"  `fee` bigint NOT NULL DEFAULT '0',\n"+
		"  `energy_total` bigint NOT NULL DEFAULT '0',\n"+
		"  `tx_total` int unsigned NOT NULL DEFAULT '0',\n"+
		"  `trx_total` int unsigned NOT NULL DEFAULT '0',\n"+
		"  `small_trx_total` int unsigned NOT NULL DEFAULT '0',\n"+
		"  `trc10_total` int unsigned NOT NULL DEFAULT '0',\n"+
		"  `usdt_total` int unsigned NOT NULL DEFAULT '0',\n"+
		"  PRIMARY KEY (`address`)\n"+
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci",
		tableName)
}

// CompactUserTokenStatsTableSQL builds the CREATE TABLE DDL for a compact
// user_token_stats_YYMMDD table clustered on PRIMARY KEY (token, user) with no
// surrogate id and no secondary indexes.
func CompactUserTokenStatsTableSQL(tableName string, compressed bool) string {
	return fmt.Sprintf("CREATE TABLE `%s` (\n"+
		"  `token` varchar(34) NOT NULL,\n"+
		"  `user` varchar(34) NOT NULL,\n"+
		"  `from_tx_count` int unsigned NOT NULL DEFAULT '0',\n"+
		"  `from_amount` varchar(128) NOT NULL DEFAULT '0',\n"+
		"  `from_fee` bigint NOT NULL DEFAULT '0',\n"+
		"  `from_energy_total` bigint NOT NULL DEFAULT '0',\n"+
		"  `from_energy_fee` bigint NOT NULL DEFAULT '0',\n"+
		"  `from_energy_usage` bigint NOT NULL DEFAULT '0',\n"+
		"  `from_energy_origin_usage` bigint NOT NULL DEFAULT '0',\n"+
		"  `from_net_usage` bigint NOT NULL DEFAULT '0',\n"+
		"  `from_net_fee` bigint NOT NULL DEFAULT '0',\n"+
		"  `to_tx_count` int unsigned NOT NULL DEFAULT '0',\n"+
		"  `to_amount` varchar(128) NOT NULL DEFAULT '0',\n"+
		"  `to_fee` bigint NOT NULL DEFAULT '0',\n"+
		"  `to_energy_total` bigint NOT NULL DEFAULT '0',\n"+
		"  `to_energy_fee` bigint NOT NULL DEFAULT '0',\n"+
		"  `to_energy_usage` bigint NOT NULL DEFAULT '0',\n"+
		"  `to_energy_origin_usage` bigint NOT NULL DEFAULT '0',\n"+
		"  `to_net_usage` bigint NOT NULL DEFAULT '0',\n"+
		"  `to_net_fee` bigint NOT NULL DEFAULT '0',\n"+
		"  PRIMARY KEY (`token`,`user`)\n"+
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci%s",
		tableName, rowFormatClause(compressed))
}

// CompactChargersTableSQL builds the CREATE TABLE DDL for the compact
// chargers table clustered on PRIMARY KEY (address) with no secondary indexes.
func CompactChargersTableSQL(tableName string) string {
	return fmt.Sprintf("CREATE TABLE `%s` (\n"+
		"  `address` varchar(34) NOT NULL,\n"+
		"  `exchange_name` varchar(128) NOT NULL DEFAULT '',\n"+
		"  `is_fake` tinyint(1) NOT NULL DEFAULT '0',\n"+
		"  PRIMARY KEY (`address`)\n"+
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci",
		tableName)
}

// CompactChargerBackupsTableSQL builds the CREATE TABLE DDL for the sparse
// charger_backups table clustered on PRIMARY KEY (address).
func CompactChargerBackupsTableSQL(tableName string) string {
	return fmt.Sprintf("CREATE TABLE `%s` (\n"+
		"  `address` varchar(34) NOT NULL,\n"+
		"  `backup_address` varchar(128) NOT NULL,\n"+
		"  PRIMARY KEY (`address`)\n"+
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci",
		tableName)
}

// CompactTransactionsTableSQL builds the CREATE TABLE DDL for new hot
// transactions_YYMMDD tables with tight non-null column types while preserving
// all 20 column names, PRIMARY KEY (id), KEY (type), and utf8mb4_0900_ai_ci
// collation for 100% /q SQL compatibility.
func CompactTransactionsTableSQL(tableName string) string {
	return fmt.Sprintf("CREATE TABLE `%s` (\n"+
		"  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n"+
		"  `height` int unsigned NOT NULL DEFAULT '0',\n"+
		"  `index` smallint unsigned NOT NULL DEFAULT '0',\n"+
		"  `type` tinyint unsigned NOT NULL DEFAULT '0',\n"+
		"  `name` varchar(34) NOT NULL DEFAULT '',\n"+
		"  `owner_addr` varchar(34) NOT NULL DEFAULT '',\n"+
		"  `from_addr` varchar(34) NOT NULL DEFAULT '',\n"+
		"  `to_addr` varchar(34) NOT NULL DEFAULT '',\n"+
		"  `amount` varchar(80) NOT NULL DEFAULT '0',\n"+
		"  `fee` bigint NOT NULL DEFAULT '0',\n"+
		"  `energy_total` bigint NOT NULL DEFAULT '0',\n"+
		"  `energy_fee` bigint NOT NULL DEFAULT '0',\n"+
		"  `energy_usage` bigint NOT NULL DEFAULT '0',\n"+
		"  `energy_origin_usage` bigint NOT NULL DEFAULT '0',\n"+
		"  `net_usage` bigint NOT NULL DEFAULT '0',\n"+
		"  `net_fee` bigint NOT NULL DEFAULT '0',\n"+
		"  `result` tinyint unsigned NOT NULL DEFAULT '0',\n"+
		"  `sig_count` tinyint unsigned NOT NULL DEFAULT '0',\n"+
		"  `method` varchar(8) NOT NULL DEFAULT '',\n"+
		"  `with_memo` tinyint(1) NOT NULL DEFAULT '0',\n"+
		"  PRIMARY KEY (`id`),\n"+
		"  KEY `idx_%s_type` (`type`)\n"+
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci",
		tableName, tableName)
}
