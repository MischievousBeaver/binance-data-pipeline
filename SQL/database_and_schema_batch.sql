-- ==================================================
-- 1. SCHEMAS
-- ==================================================

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS warehouse;
CREATE SCHEMA IF NOT EXISTS audit;
CREATE SCHEMA IF NOT EXISTS quarantine;

-- ==================================================
-- 2. AUDIT
-- ==================================================

CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    run_id UUID PRIMARY KEY DEFAULT uuidv7(),
    pipeline_name TEXT NOT NULL,
    status TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ,
    records_extracted BIGINT NOT NULL DEFAULT 0,
    records_loaded BIGINT NOT NULL DEFAULT 0,
    records_rejected BIGINT NOT NULL DEFAULT 0,
    error_message TEXT,

    CONSTRAINT status_check
        CHECK (status IN ('running', 'success', 'failed')),

    CONSTRAINT pipeline_run_count_check
        CHECK (
            records_extracted >= 0
            AND records_loaded >= 0
            AND records_rejected >= 0
        ),

    CONSTRAINT time_check
        CHECK (
            finished_at IS NULL OR finished_at >= started_at
        )
);

-- ==================================================
-- 3. QUARANTINE
-- ==================================================

CREATE TABLE IF NOT EXISTS quarantine.rejected_records(
    rejected_id UUID PRIMARY KEY DEFAULT uuidv7(),
    run_id UUID REFERENCES audit.pipeline_runs(run_id),
    table_name TEXT NOT NULL,
    record JSONB NOT NULL,
    error_message TEXT NOT NULL,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- ==================================================
-- 4. RAW TABLES
-- ==================================================

CREATE TABLE IF NOT EXISTS raw.exchange_info (
    raw_id UUID PRIMARY KEY DEFAULT uuidv7(),
    market TEXT NOT NULL,
    symbol TEXT,
    status TEXT,
    "baseAsset" TEXT,
    "baseAssetPrecision" INTEGER,
    "quoteAsset" TEXT,
    "quotePrecision" INTEGER,
    "quoteAssetPrecision" INTEGER,
    "baseCommissionPrecision" INTEGER,
    "quoteCommissionPrecision" INTEGER,
    "orderTypes" JSONB,
    "icebergAllowed" BOOLEAN,
    "ocoAllowed" BOOLEAN,
    "otoAllowed" BOOLEAN,
    "opoAllowed" BOOLEAN,
    "quoteOrderQtyMarketAllowed" BOOLEAN,
    "allowTrailingStop" BOOLEAN,
    "cancelReplaceAllowed" BOOLEAN,
    "amendAllowed" BOOLEAN,
    "pegInstructionsAllowed" BOOLEAN,
    "isSpotTradingAllowed" BOOLEAN,
    "isMarginTradingAllowed" BOOLEAN,
    filters JSONB,
    permissions JSONB,
    "permissionSets" JSONB,
    "defaultSelfTradePreventionMode" TEXT,
    "allowedSelfTradePreventionModes" JSONB,
    run_id UUID REFERENCES audit.pipeline_runs(run_id),
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS raw.funding_rates (
    raw_id UUID PRIMARY KEY DEFAULT uuidv7(),
    market TEXT NOT NULL,
    symbol TEXT,
    "fundingTime" BIGINT,
    "fundingRate" TEXT,
    "markPrice" TEXT,
    "rateType" TEXT,
    run_id UUID REFERENCES audit.pipeline_runs(run_id),
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS raw.klines (
    raw_id UUID PRIMARY KEY DEFAULT uuidv7(),
    market TEXT NOT NULL,
    open_time TEXT,
    open TEXT,
    high TEXT,
    low TEXT,
    close TEXT,
    volume TEXT,
    close_time TEXT,
    quote_volume TEXT,
    trade_count BIGINT,
    taker_buy_base_volume TEXT,
    taker_buy_quote_volume TEXT,
    ignore TEXT,
    symbol TEXT,
    interval TEXT,
    run_id UUID REFERENCES audit.pipeline_runs(run_id),
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- ==================================================
-- 5. STAGING TABLES
-- ==================================================

CREATE TABLE IF NOT EXISTS staging.exchange_info (
    symbol TEXT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    market TEXT NOT NULL,
    status TEXT NOT NULL,
    base_asset TEXT NOT NULL,
    quote_asset TEXT NOT NULL,
    base_asset_precision INTEGER,
    quote_asset_precision INTEGER,
    base_commission_precision INTEGER,
    quote_commission_precision INTEGER,

    order_types TEXT[],
    allowed_self_trade_prevention_modes TEXT[],
    default_self_trade_prevention_mode TEXT,

    iceberg_allowed BOOLEAN,
    oco_allowed BOOLEAN,
    oto_allowed BOOLEAN,
    opo_allowed BOOLEAN,
    quote_order_qty_market_allowed BOOLEAN,
    allow_trailing_stop BOOLEAN,
    cancel_replace_allowed BOOLEAN,
    amend_allowed BOOLEAN,
    peg_instructions_allowed BOOLEAN,
    is_spot_trading_allowed BOOLEAN,
    is_margin_trading_allowed BOOLEAN,

    tick_size NUMERIC(38,18),
    step_size NUMERIC(38,18),
    min_notional NUMERIC(38,18),

    row_hash CHAR(64) NOT NULL,
    run_id UUID REFERENCES audit.pipeline_runs(run_id),
    staged_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (symbol, observed_at, market)
);

CREATE TABLE IF NOT EXISTS staging.funding_rates (
    symbol TEXT NOT NULL,
    market TEXT NOT NULL,
    funding_time TIMESTAMPTZ NOT NULL,
    funding_rate NUMERIC(38,18) NOT NULL,
    mark_price NUMERIC(38,18),
    rate_type TEXT NOT NULL,

    run_id UUID REFERENCES audit.pipeline_runs(run_id),
    staged_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (symbol, funding_time, rate_type, market)
);

CREATE TABLE IF NOT EXISTS staging.klines (
    symbol TEXT NOT NULL,
    market TEXT NOT NULL,
    interval TEXT NOT NULL,
    open_time TIMESTAMPTZ NOT NULL,
    close_time TIMESTAMPTZ NOT NULL,

    open NUMERIC(38,18) NOT NULL,
    high NUMERIC(38,18) NOT NULL,
    low NUMERIC(38,18) NOT NULL,
    close NUMERIC(38,18) NOT NULL,
    volume NUMERIC(38,18) NOT NULL,
    quote_volume NUMERIC(38,18) NOT NULL,
    trade_count BIGINT NOT NULL,
    taker_buy_base_volume NUMERIC(38,18) NOT NULL,
    taker_buy_quote_volume NUMERIC(38,18) NOT NULL,

    run_id UUID REFERENCES audit.pipeline_runs(run_id),
    staged_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (symbol, interval, open_time, market),

    CONSTRAINT price_check CHECK (high >= low),

    CONSTRAINT time_check CHECK (close_time > open_time),

    CONSTRAINT positive_prices_check
    CHECK (
        open > 0
        AND high > 0
        AND low > 0
        AND close > 0
    ),

    CONSTRAINT candle_price_range_check
    CHECK (
        low <= open AND open <= high
        AND low <= close AND close <= high
    ),

    CONSTRAINT nonnegative_values_check
    CHECK (
        volume >= 0
        AND quote_volume >= 0
        AND trade_count >= 0
        AND taker_buy_base_volume >= 0
        AND taker_buy_quote_volume >= 0
    ),

    CONSTRAINT taker_volume_check
    CHECK (
        taker_buy_base_volume <= volume
        AND taker_buy_quote_volume <= quote_volume
    )
);

-- ==================================================
-- 6. WAREHOUSE TABLES
-- ==================================================

-- ========== DIMENSIONS ==========

CREATE TABLE IF NOT EXISTS warehouse.dim_asset (
    asset_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    asset_code TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS warehouse.dim_interval (
    interval_id SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    interval_code TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS warehouse.dim_instrument (
    instrument_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    market TEXT NOT NULL,
    symbol TEXT NOT NULL,
    base_asset_id BIGINT REFERENCES warehouse.dim_asset(asset_id),
    quote_asset_id BIGINT REFERENCES warehouse.dim_asset(asset_id),
    first_seen_at TIMESTAMPTZ NOT NULL,
    run_id UUID REFERENCES audit.pipeline_runs(run_id),

    CONSTRAINT instrument_market_check CHECK (market IN ('spot', 'futures')),
    UNIQUE (market, symbol)
);

CREATE TABLE IF NOT EXISTS warehouse.dim_instrument_config (
    config_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    instrument_id BIGINT NOT NULL REFERENCES warehouse.dim_instrument(instrument_id),

    status TEXT NOT NULL,
    base_asset_precision INTEGER,
    quote_asset_precision INTEGER,
    is_spot_trading_allowed BOOLEAN,
    is_margin_trading_allowed BOOLEAN,
    tick_size NUMERIC(38,18),
    step_size NUMERIC(38,18),
    min_notional NUMERIC(38,18),

    row_hash CHAR(64) NOT NULL,
    valid_from TIMESTAMPTZ NOT NULL,
    valid_to TIMESTAMPTZ NOT NULL DEFAULT 'infinity',
    is_current BOOLEAN NOT NULL DEFAULT TRUE,
    run_id UUID REFERENCES audit.pipeline_runs(run_id),

    CONSTRAINT config_range_check CHECK (valid_to > valid_from),
    CONSTRAINT config_precision_check CHECK (
        base_asset_precision >= 0 AND quote_asset_precision >= 0
    ),
    CONSTRAINT config_filter_check CHECK (
        tick_size >= 0 AND step_size >= 0 AND min_notional >= 0
    )
);

CREATE UNIQUE INDEX IF NOT EXISTS one_current_config_per_instrument
    ON warehouse.dim_instrument_config (instrument_id)
    WHERE is_current;

-- ========== FACTS ==========

CREATE TABLE IF NOT EXISTS warehouse.fact_candle (
    instrument_id BIGINT NOT NULL REFERENCES warehouse.dim_instrument(instrument_id),
    interval_id SMALLINT NOT NULL REFERENCES warehouse.dim_interval(interval_id),
    open_time TIMESTAMPTZ NOT NULL,
    close_time TIMESTAMPTZ NOT NULL,

    open NUMERIC(38,18) NOT NULL,
    high NUMERIC(38,18) NOT NULL,
    low NUMERIC(38,18) NOT NULL,
    close NUMERIC(38,18) NOT NULL,
    volume NUMERIC(38,18) NOT NULL,
    quote_volume NUMERIC(38,18) NOT NULL,
    trade_count BIGINT NOT NULL,
    taker_buy_base_volume NUMERIC(38,18) NOT NULL,
    taker_buy_quote_volume NUMERIC(38,18) NOT NULL,

    run_id UUID REFERENCES audit.pipeline_runs(run_id),
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (instrument_id, interval_id, open_time),

    CONSTRAINT candle_time_check CHECK (close_time > open_time),
    CONSTRAINT candle_positive_prices_check CHECK (
        open > 0 AND high > 0 AND low > 0 AND close > 0
    ),
    CONSTRAINT candle_price_range_check CHECK (
        low <= open AND open <= high AND low <= close AND close <= high
    ),
    CONSTRAINT candle_nonnegative_check CHECK (
        volume >= 0 AND quote_volume >= 0 AND trade_count >= 0
        AND taker_buy_base_volume >= 0 AND taker_buy_quote_volume >= 0
    ),
    CONSTRAINT candle_taker_volume_check CHECK (
        taker_buy_base_volume <= volume AND taker_buy_quote_volume <= quote_volume
    )
);

CREATE TABLE IF NOT EXISTS warehouse.fact_funding (
    instrument_id BIGINT NOT NULL REFERENCES warehouse.dim_instrument(instrument_id),
    funding_time TIMESTAMPTZ NOT NULL,
    rate_type TEXT NOT NULL,
    funding_rate NUMERIC(38,18) NOT NULL,
    mark_price NUMERIC(38,18),

    run_id UUID REFERENCES audit.pipeline_runs(run_id),
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (instrument_id, funding_time, rate_type),
    CONSTRAINT funding_mark_price_check CHECK (mark_price > 0)
);

INSERT INTO warehouse.dim_interval (interval_code)
VALUES ('1m'), ('30m'), ('1h'), ('1d'), ('1w'), ('1M')
ON CONFLICT (interval_code) DO NOTHING;