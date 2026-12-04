package io.github.triet2809.surveillance.common;

/**
 * Side of the aggressive (taker) order in a trade.
 * Binance sends {@code m} = "buyer is maker": {@code m=true} means the seller crossed the
 * spread, so the taker side is {@link #SELL}.
 */
public enum TakerSide {
    BUY,
    SELL;

    public static TakerSide fromBuyerIsMaker(boolean buyerIsMaker) {
        return buyerIsMaker ? SELL : BUY;
    }
}
