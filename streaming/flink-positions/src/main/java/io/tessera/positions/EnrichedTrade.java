package io.tessera.positions;

/** A trade event with the security attributes the position logic needs. */
public record EnrichedTrade(TradeEvent trade, String currency, String primaryMic, String assetClass, int securityVersion) {}
