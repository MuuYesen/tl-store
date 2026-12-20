"""MT5 and cTrader execution factories declare that their account must be polled (TradeLearn reads the flag)."""


def test_mt5_and_ctrader_factories_declare_account_polling():
    from tl_store.ctrader.factories import CTraderExecutionClientFactory
    from tl_store.mt5.native_execution import MT5ExecutionClientFactory
    assert CTraderExecutionClientFactory._tradelearn_account_poll is True
    assert MT5ExecutionClientFactory._tradelearn_account_poll is True
