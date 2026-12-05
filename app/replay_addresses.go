package app

import (
	"strings"

	sdk "github.com/cosmos/cosmos-sdk/types"
	authtypes "github.com/cosmos/cosmos-sdk/x/auth/types"
	"github.com/ethereum/go-ethereum/common"
	abci "github.com/tendermint/tendermint/abci/types"

	utiltypes "github.com/kava-labs/kava/x/evmutil/types"
)

// replayAffectedAddresses preserves the writer's event candidates, including
// native conversions which do not pass through a signed EVM message.
func replayAffectedAddresses(begin, end []abci.Event, results []*abci.ResponseDeliverTx) map[common.Address]struct{} {
	addresses := make(map[common.Address]struct{})
	collect := func(events []abci.Event, tx bool) {
		for _, event := range events {
			attrs := eventAttrs(event)
			var fields []string
			switch event.Type {
			case "transfer":
				fields = []string{"recipient", "sender"}
			case "coin_received":
				fields = []string{"receiver"}
			case "coin_spent":
				fields = []string{"spender"}
			case utiltypes.EventTypeConvertCosmosCoinToERC20, utiltypes.EventTypeConvertCosmosCoinFromERC20, utiltypes.EventTypeConvertCoinToERC20, utiltypes.EventTypeConvertERC20ToCoin:
				if !tx || !common.IsHexAddress(attrs[utiltypes.AttributeKeyERC20Address]) {
					continue
				}
				user := attrs[utiltypes.AttributeKeyInitiator]
				if event.Type == utiltypes.EventTypeConvertCosmosCoinToERC20 || event.Type == utiltypes.EventTypeConvertCoinToERC20 {
					user = attrs["receiver"]
				}
				addr, ok := parseCosmosAddress(user)
				if !ok {
					continue
				}
				addresses[addr] = struct{}{}
				addresses[common.HexToAddress(attrs[utiltypes.AttributeKeyERC20Address])] = struct{}{}
				if event.Type == utiltypes.EventTypeConvertCoinToERC20 || event.Type == utiltypes.EventTypeConvertERC20ToCoin {
					addresses[common.BytesToAddress(authtypes.NewModuleAddress(utiltypes.ModuleName))] = struct{}{}
				}
			}
			for _, field := range fields {
				if addr, ok := parseCosmosAddress(attrs[field]); ok {
					addresses[addr] = struct{}{}
				}
			}
		}
	}
	collect(begin, false)
	collect(end, false)
	for _, res := range results {
		collect(res.Events, true)
	}
	return addresses
}

func eventAttrs(event abci.Event) map[string]string {
	m := make(map[string]string)
	for _, attr := range event.Attributes {
		m[string(attr.Key)] = string(attr.Value)
	}
	return m
}

// parseCosmosAddress parses a hex (0x...) or bech32 (kava1...) address
// into an EVM common.Address.
func parseCosmosAddress(s string) (common.Address, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return common.Address{}, false
	}
	if common.IsHexAddress(s) {
		return common.HexToAddress(s), true
	}
	// Try bech32 decoding (kava1..., cosmos1..., etc.)
	accAddr, err := sdk.AccAddressFromBech32(s)
	if err == nil && len(accAddr) == 20 {
		return common.BytesToAddress(accAddr), true
	}
	return common.Address{}, false
}
