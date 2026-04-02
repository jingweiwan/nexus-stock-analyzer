import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import fetch from "node-fetch";

// ============================================================================
// Section 1: Types
// ============================================================================

interface CompanyProfile {
  country: string;
  currency: string;
  exchange: string;
  finnhubIndustry: string;
  ipo: string;
  logo: string;
  marketCapitalization: number;
  name: string;
  phone: string;
  shareOutstanding: number;
  ticker: string;
  weburl: string;
}

interface Quote {
  c: number;
  d: number;
  dp: number;
  h: number;
  l: number;
  o: number;
  pc: number;
  t: number;
}

interface MetricData {
  metric: Record<string, number | null>;
  metricType: string;
  symbol: string;
}

interface Recommendation {
  buy: number;
  hold: number;
  sell: number;
  strongBuy: number;
  strongSell: number;
  period: string;
  symbol: string;
}

interface NewsItem {
  category: string;
  datetime: number;
  headline: string;
  id: number;
  image: string;
  related: string;
  source: string;
  summary: string;
  url: string;
}

interface AggregateIndicator {
  technicalAnalysis: {
    count: { buy: number; neutral: number; sell: number };
    signal: string;
  };
  trend: {
    adx: number;
    trending: boolean;
  };
}

interface CandleData {
  c: number[]; // close
  h: number[]; // high
  l: number[]; // low
  o: number[]; // open
  v: number[]; // volume
  t: number[]; // timestamp
  s: string; // status
}

interface EarningsData {
  actual: number | null;
  estimate: number | null;
  period: string;
  quarter: number;
  surprise: number | null;
  surprisePercent: number | null;
  symbol: string;
  year: number;
}

interface StockData {
  symbol: string;
  profile: CompanyProfile | null;
  quote: Quote | null;
  metrics: MetricData | null;
  recommendations: Recommendation[] | null;
  news: NewsItem[] | null;
  peers: string[] | null;
  technicals: AggregateIndicator | null;
  candles: CandleData | null;
  earnings: EarningsData[] | null;
  peerData: Map<string, { quote: Quote | null; metrics: MetricData | null }>;
}

// ============================================================================
// Section 2: Console Utilities
// ============================================================================

const c = {
  reset: "\x1b[0m",
  bright: "\x1b[1m",
  red: "\x1b[31m",
  green: "\x1b[32m",
  yellow: "\x1b[33m",
  blue: "\x1b[34m",
  cyan: "\x1b[36m",
  gray: "\x1b[90m",
};

const log = (color: string, msg: string) =>
  console.log(`${color}${msg}${c.reset}`);
const progress = (msg: string) => log(c.cyan, `► ${msg}`);
const success = (msg: string) => log(c.green, `✓ ${msg}`);
const warn = (msg: string) => log(c.yellow, `⚠ ${msg}`);

// ============================================================================
// Section 3: Number Formatting
// ============================================================================

function formatMarketCap(valueMillion: number | null | undefined): string {
  if (valueMillion == null) return "N/A";
  if (valueMillion >= 1_000_000)
    return `$${(valueMillion / 1_000_000).toFixed(2)}T`;
  if (valueMillion >= 1_000) return `$${(valueMillion / 1_000).toFixed(2)}B`;
  return `$${valueMillion.toFixed(2)}M`;
}

function formatPercent(value: number | null | undefined): string {
  if (value == null) return "N/A";
  const sign = value >= 0 ? "+" : "";
  return `${sign}${value.toFixed(2)}%`;
}

function formatPrice(value: number | null | undefined): string {
  if (value == null || value === 0) return "N/A";
  return `$${value.toFixed(2)}`;
}

function formatNum(value: number | null | undefined, decimals = 2): string {
  if (value == null) return "N/A";
  return value.toFixed(decimals);
}

function formatDate(timestamp: number): string {
  return new Date(timestamp * 1000).toLocaleDateString("en-US", {
    year: "numeric",
    month: "short",
    day: "numeric",
  });
}

function m(metrics: MetricData | null, key: string): number | null {
  return metrics?.metric?.[key] ?? null;
}

// ============================================================================
// Section 4: API Client with Rate Limiter
// ============================================================================

const API_BASE = "https://finnhub.io/api/v1";
const API_KEY = process.env.FINNHUB_API_KEY ?? "";

class RateLimiter {
  private timestamps: number[] = [];
  private maxCalls = 55;
  private windowMs = 60_000;

  async waitIfNeeded(): Promise<void> {
    const now = Date.now();
    this.timestamps = this.timestamps.filter((t) => now - t < this.windowMs);
    if (this.timestamps.length >= this.maxCalls) {
      const waitMs = this.windowMs - (now - this.timestamps[0]!) + 100;
      warn(
        `Rate limit approaching, waiting ${(waitMs / 1000).toFixed(1)}s...`
      );
      await new Promise((r) => setTimeout(r, waitMs));
    }
    this.timestamps.push(Date.now());
  }
}

const rateLimiter = new RateLimiter();

async function finnhubFetch<T>(
  endpoint: string,
  params: Record<string, string> = {}
): Promise<T | null> {
  await rateLimiter.waitIfNeeded();
  const url = `${API_BASE}${endpoint}?${new URLSearchParams({ ...params, token: API_KEY })}`;

  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      const res = await fetch(url);
      if (res.status === 429) {
        const wait = Math.pow(2, attempt + 1) * 1000;
        warn(`Rate limited (429), retrying in ${wait / 1000}s...`);
        await new Promise((r) => setTimeout(r, wait));
        continue;
      }
      if (!res.ok) {
        warn(`API error ${res.status} for ${endpoint}`);
        return null;
      }
      return (await res.json()) as T;
    } catch (err) {
      warn(`Fetch failed for ${endpoint}: ${(err as Error).message}`);
      if (attempt < 2) await new Promise((r) => setTimeout(r, 1000));
    }
  }
  return null;
}

// ============================================================================
// Section 5: Data Fetching Orchestrator
// ============================================================================

async function fetchStockData(symbol: string): Promise<StockData> {
  progress(`Fetching data for ${symbol}...`);

  const today = new Date();
  const thirtyDaysAgo = new Date(today.getTime() - 30 * 24 * 60 * 60 * 1000);
  const oneYearAgo = new Date(today.getTime() - 365 * 24 * 60 * 60 * 1000);
  const toDate = today.toISOString().split("T")[0]!;
  const fromDate = thirtyDaysAgo.toISOString().split("T")[0]!;

  // Wave 1: core data (9 endpoints)
  progress("Wave 1: Fetching core data (9 endpoints)...");
  const [
    profile,
    quote,
    metrics,
    recommendations,
    news,
    peers,
    technicals,
    candles,
    earnings,
  ] = await Promise.all([
    finnhubFetch<CompanyProfile>("/stock/profile2", { symbol }),
    finnhubFetch<Quote>("/quote", { symbol }),
    finnhubFetch<MetricData>("/stock/metric", { symbol, metric: "all" }),
    finnhubFetch<Recommendation[]>("/stock/recommendation", { symbol }),
    finnhubFetch<NewsItem[]>("/company-news", {
      symbol,
      from: fromDate,
      to: toDate,
    }),
    finnhubFetch<string[]>("/stock/peers", { symbol }),
    finnhubFetch<AggregateIndicator>("/scan/technical-indicator", {
      symbol,
      resolution: "D",
    }),
    finnhubFetch<CandleData>("/stock/candle", {
      symbol,
      resolution: "W",
      from: Math.floor(oneYearAgo.getTime() / 1000).toString(),
      to: Math.floor(today.getTime() / 1000).toString(),
    }),
    finnhubFetch<EarningsData[]>("/stock/earnings", { symbol, limit: "8" }),
  ]);

  success("Core data fetched");

  if (!profile || !profile.name) {
    throw new Error(
      `Symbol "${symbol}" not found. Please check the ticker symbol.`
    );
  }

  // Wave 2: peer data
  const peerData = new Map<
    string,
    { quote: Quote | null; metrics: MetricData | null }
  >();

  const peerSymbols = (peers ?? []).filter((p) => p !== symbol).slice(0, 5);

  if (peerSymbols.length > 0) {
    progress(`Wave 2: Fetching data for ${peerSymbols.length} peers...`);
    const peerResults = await Promise.all(
      peerSymbols.map(async (peer) => {
        const [pq, pm] = await Promise.all([
          finnhubFetch<Quote>("/quote", { symbol: peer }),
          finnhubFetch<MetricData>("/stock/metric", {
            symbol: peer,
            metric: "all",
          }),
        ]);
        return { peer, quote: pq, metrics: pm };
      })
    );
    for (const { peer, quote: pq, metrics: pm } of peerResults) {
      peerData.set(peer, { quote: pq, metrics: pm });
    }
    success("Peer data fetched");
  }

  return {
    symbol,
    profile,
    quote,
    metrics,
    recommendations,
    news,
    peers: peerSymbols,
    technicals,
    candles,
    earnings,
    peerData,
  };
}

// ============================================================================
// Section 6: Report Generator
// ============================================================================

function generateReport(data: StockData): string {
  const sections = [
    generateHeader(data),
    generateCompanyOverview(data),
    generatePriceValuation(data),
    generatePriceChart(data),
    generateFinancialHealth(data),
    generateEarningsChart(data),
    generateTechnicalAnalysis(data),
    generateAnalystConsensus(data),
    generateRecentNews(data),
    generatePeerComparison(data),
    generateRiskAssessment(data),
    generateSummary(data),
  ];

  return sections.filter(Boolean).join("\n\n---\n\n");
}

function generateHeader(data: StockData): string {
  const date = new Date().toLocaleDateString("en-US", {
    year: "numeric",
    month: "long",
    day: "numeric",
  });
  return `# ${data.profile!.name} (${data.symbol}) - Deep Analysis Report

> Generated on ${date} | Data source: Finnhub API`;
}

function generateCompanyOverview(data: StockData): string {
  const p = data.profile!;
  return `## 1. Company Overview

| Field | Value |
|-------|-------|
| **Company** | ${p.name} |
| **Ticker** | ${p.ticker} (${p.exchange}) |
| **Industry** | ${p.finnhubIndustry} |
| **Country** | ${p.country} |
| **Currency** | ${p.currency} |
| **IPO Date** | ${p.ipo} |
| **Market Cap** | ${formatMarketCap(p.marketCapitalization)} |
| **Shares Outstanding** | ${p.shareOutstanding ? p.shareOutstanding.toFixed(2) + "M" : "N/A"} |
| **Website** | ${p.weburl} |`;
}

function generatePriceValuation(data: StockData): string {
  const q = data.quote;
  const met = data.metrics;

  const price = formatPrice(q?.c);
  const change = q ? `${q.d >= 0 ? "+" : ""}${q.d?.toFixed(2)}` : "N/A";
  const changePct = q ? formatPercent(q.dp) : "N/A";

  const high52 = m(met, "52WeekHigh");
  const low52 = m(met, "52WeekLow");
  let rangePosition = "N/A";
  let rangeBar = "";
  if (high52 != null && low52 != null && q?.c) {
    const pct = ((q.c - low52) / (high52 - low52)) * 100;
    rangePosition = `${pct.toFixed(1)}%`;
    // Visual range bar
    const pos = Math.round(pct / 5);
    rangeBar = `\n\n**52-Week Position:**\n\`\`\`\n${formatPrice(low52)} ${"░".repeat(Math.max(0, pos))}▓${"░".repeat(Math.max(0, 20 - pos))} ${formatPrice(high52)}\n${"".padStart(pos + formatPrice(low52)!.length + 1)}▲ ${formatPrice(q.c)}\n\`\`\``;
  }

  return `## 2. Price & Valuation

### Current Price
| Metric | Value |
|--------|-------|
| **Price** | ${price} |
| **Daily Change** | ${change} (${changePct}) |
| **Open** | ${formatPrice(q?.o)} |
| **Day High / Low** | ${formatPrice(q?.h)} / ${formatPrice(q?.l)} |
| **Previous Close** | ${formatPrice(q?.pc)} |
| **52-Week High** | ${formatPrice(high52)} |
| **52-Week Low** | ${formatPrice(low52)} |
| **Position in Range** | ${rangePosition} |${rangeBar}

### Valuation Ratios
| Ratio | Value |
|-------|-------|
| **P/E (TTM)** | ${formatNum(m(met, "peBasicExclExtraTTM"))} |
| **P/B (Annual)** | ${formatNum(m(met, "pbAnnual"))} |
| **P/S (TTM)** | ${formatNum(m(met, "psTTM"))} |
| **EV/EBITDA** | ${formatNum(m(met, "currentEv/ebitdaTTM"))} |
| **Dividend Yield** | ${formatPercent(m(met, "dividendYieldIndicatedAnnual"))} |`;
}

// ---------- Price Chart (Mermaid xychart) ----------

function generatePriceChart(data: StockData): string {
  const candles = data.candles;
  if (!candles || candles.s !== "ok" || !candles.c || candles.c.length === 0) {
    return "";
  }

  // Sample ~24 data points for a clean chart
  const prices = candles.c;
  const timestamps = candles.t;
  const step = Math.max(1, Math.floor(prices.length / 24));
  const sampled: { label: string; price: number }[] = [];
  for (let i = 0; i < prices.length; i += step) {
    const d = new Date(timestamps[i]! * 1000);
    const label = `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}`;
    sampled.push({ label, price: Math.round(prices[i]! * 100) / 100 });
  }

  // Deduplicate labels by appending week indicator
  const labelCounts = new Map<string, number>();
  for (const s of sampled) {
    labelCounts.set(s.label, (labelCounts.get(s.label) ?? 0) + 1);
  }
  const labelIndex = new Map<string, number>();
  const labels = sampled.map((s) => {
    if (labelCounts.get(s.label)! > 1) {
      const idx = (labelIndex.get(s.label) ?? 0) + 1;
      labelIndex.set(s.label, idx);
      return `"${s.label}-W${idx}"`;
    }
    return `"${s.label}"`;
  });

  const priceValues = sampled.map((s) => s.price);
  const minP = Math.floor(Math.min(...priceValues) * 0.95);
  const maxP = Math.ceil(Math.max(...priceValues) * 1.05);

  return `## 3. Price Trend (1 Year Weekly)

\`\`\`mermaid
xychart-beta
    title "${data.symbol} Weekly Close Price"
    x-axis [${labels.join(", ")}]
    y-axis "Price ($)" ${minP} --> ${maxP}
    line [${priceValues.join(", ")}]
\`\`\``;
}

// ---------- Financial Health ----------

function generateFinancialHealth(data: StockData): string {
  const met = data.metrics;

  const indicator = (
    val: number | null,
    good: (v: number) => boolean
  ): string => {
    if (val == null) return "N/A";
    return good(val) ? `${formatNum(val)} ✅` : `${formatNum(val)} ⚠️`;
  };

  // Mermaid chart for margins comparison
  const grossM = m(met, "grossMarginTTM");
  const opM = m(met, "operatingMarginTTM");
  const netM = m(met, "netProfitMarginTTM");

  let marginsChart = "";
  if (grossM != null || opM != null || netM != null) {
    marginsChart = `
### Profitability Margins Chart

\`\`\`mermaid
xychart-beta
    title "Profit Margins (%)"
    x-axis ["Gross Margin", "Operating Margin", "Net Margin"]
    y-axis "Percentage (%)" 0 --> ${Math.ceil(Math.max(grossM ?? 0, opM ?? 0, netM ?? 0) * 1.2)}
    bar [${grossM ?? 0}, ${opM ?? 0}, ${netM ?? 0}]
\`\`\``;
  }

  // Returns radar-style comparison using bar chart
  const roe = m(met, "roeTTM");
  const roa = m(met, "roaTTM");
  const roi = m(met, "roiTTM");

  let returnsChart = "";
  if (roe != null || roa != null || roi != null) {
    const maxReturn = Math.max(
      Math.abs(roe ?? 0),
      Math.abs(roa ?? 0),
      Math.abs(roi ?? 0)
    );
    returnsChart = `
### Returns Chart

\`\`\`mermaid
xychart-beta
    title "Return Metrics (%)"
    x-axis ["ROE", "ROA", "ROI"]
    y-axis "Percentage (%)" 0 --> ${Math.ceil(maxReturn * 1.2)}
    bar [${Math.max(0, roe ?? 0)}, ${Math.max(0, roa ?? 0)}, ${Math.max(0, roi ?? 0)}]
\`\`\``;
  }

  return `## 4. Financial Health

### Growth
| Metric | Value |
|--------|-------|
| **Revenue Growth (YoY TTM)** | ${formatPercent(m(met, "revenueGrowthTTMYoy"))} |
| **Revenue Growth (3Y)** | ${formatPercent(m(met, "revenueGrowth3Y"))} |
| **Revenue Growth (5Y)** | ${formatPercent(m(met, "revenueGrowth5Y"))} |
| **EPS Growth (TTM)** | ${formatPercent(m(met, "epsGrowthTTMYoy"))} |
| **EPS Growth (3Y)** | ${formatPercent(m(met, "epsGrowth3Y"))} |

### Profitability
| Metric | Value | Health |
|--------|-------|--------|
| **Gross Margin** | ${formatPercent(grossM)} | ${grossM != null && grossM > 40 ? "✅ Strong" : grossM != null && grossM > 20 ? "➖ Average" : "⚠️ Low"} |
| **Operating Margin** | ${formatPercent(opM)} | ${opM != null && opM > 20 ? "✅ Strong" : opM != null && opM > 10 ? "➖ Average" : "⚠️ Low"} |
| **Net Profit Margin** | ${formatPercent(netM)} | ${netM != null && netM > 15 ? "✅ Strong" : netM != null && netM > 5 ? "➖ Average" : "⚠️ Low"} |
${marginsChart}

### Returns
| Metric | Value |
|--------|-------|
| **ROE (TTM)** | ${indicator(roe, (v) => v > 15)} |
| **ROA (TTM)** | ${indicator(roa, (v) => v > 5)} |
| **ROI (TTM)** | ${indicator(roi, (v) => v > 10)} |
| **ROIC (TTM)** | ${indicator(m(met, "roicTTM"), (v) => v > 10)} |
${returnsChart}

### Leverage & Liquidity
| Metric | Value |
|--------|-------|
| **Debt/Equity (Annual)** | ${indicator(m(met, "totalDebt/totalEquityAnnual"), (v) => v < 1.5)} |
| **Debt/Equity (Quarterly)** | ${indicator(m(met, "totalDebt/totalEquityQuarterly"), (v) => v < 1.5)} |
| **Current Ratio (Annual)** | ${indicator(m(met, "currentRatioAnnual"), (v) => v > 1)} |
| **Current Ratio (Quarterly)** | ${indicator(m(met, "currentRatioQuarterly"), (v) => v > 1)} |
| **Quick Ratio (Annual)** | ${indicator(m(met, "quickRatioAnnual"), (v) => v > 0.8)} |`;
}

// ---------- Earnings Chart ----------

function generateEarningsChart(data: StockData): string {
  const earnings = data.earnings;
  if (!earnings || earnings.length === 0) return "";

  const sorted = [...earnings].reverse(); // oldest first
  const labels = sorted.map((e) => `"Q${e.quarter} ${e.year}"`);
  const actuals = sorted.map((e) => e.actual ?? 0);
  const estimates = sorted.map((e) => e.estimate ?? 0);
  const allVals = [...actuals, ...estimates].filter((v) => v !== 0);
  const minE = Math.floor(Math.min(...allVals, 0) * 1.2);
  const maxE = Math.ceil(Math.max(...allVals) * 1.2);

  let surpriseTable =
    "| Quarter | Actual EPS | Estimate EPS | Surprise | Surprise % |\n";
  surpriseTable +=
    "|---------|-----------|-------------|----------|------------|\n";
  for (const e of sorted) {
    const beat =
      e.surprise != null && e.surprise > 0
        ? " ✅"
        : e.surprise != null && e.surprise < 0
          ? " ❌"
          : "";
    surpriseTable += `| Q${e.quarter} ${e.year} | ${formatNum(e.actual)} | ${formatNum(e.estimate)} | ${e.surprise != null ? (e.surprise >= 0 ? "+" : "") + e.surprise.toFixed(4) : "N/A"}${beat} | ${e.surprisePercent != null ? formatPercent(e.surprisePercent) : "N/A"} |\n`;
  }

  return `## 5. Earnings History

\`\`\`mermaid
xychart-beta
    title "EPS: Actual vs Estimate"
    x-axis [${labels.join(", ")}]
    y-axis "EPS ($)" ${minE} --> ${maxE}
    bar [${actuals.join(", ")}]
    line [${estimates.join(", ")}]
\`\`\`

> Bar = Actual EPS | Line = Estimate EPS

${surpriseTable}`;
}

// ---------- Technical Analysis ----------

function generateTechnicalAnalysis(data: StockData): string {
  const tech = data.technicals;
  if (!tech) {
    return `## 6. Technical Analysis\n\n> Technical indicator data is not available for this symbol (requires premium API).`;
  }

  const signal = tech.technicalAnalysis.signal.toUpperCase();
  const counts = tech.technicalAnalysis.count;
  const trending = tech.trend.trending;
  const adx = tech.trend.adx;

  const signalEmoji =
    signal === "BUY" ? "🟢" : signal === "SELL" ? "🔴" : "🟡";

  let interpretation = "";
  if (signal === "BUY" && adx > 25) {
    interpretation =
      "Strong bullish signal with a confirmed uptrend. Technical indicators are aligned for potential upside.";
  } else if (signal === "BUY") {
    interpretation =
      "Bullish signal but trend is weak. Consider waiting for trend confirmation.";
  } else if (signal === "SELL" && adx > 25) {
    interpretation =
      "Strong bearish signal with a confirmed downtrend. Technical indicators suggest downside risk.";
  } else if (signal === "SELL") {
    interpretation =
      "Bearish signal but trend is not strongly established. Watch for trend development.";
  } else {
    interpretation =
      "Technical indicators are mixed, suggesting consolidation or uncertainty.";
  }

  return `## 6. Technical Analysis

### Overall Signal: ${signalEmoji} ${signal}

\`\`\`mermaid
pie title "Technical Indicator Distribution"
    "Buy" : ${counts.buy}
    "Neutral" : ${counts.neutral}
    "Sell" : ${counts.sell}
\`\`\`

| Metric | Value |
|--------|-------|
| **Buy Signals** | ${counts.buy} |
| **Neutral Signals** | ${counts.neutral} |
| **Sell Signals** | ${counts.sell} |
| **Trending** | ${trending ? "Yes ✅" : "No (Sideways)"} |
| **ADX (Trend Strength)** | ${formatNum(adx)} ${adx > 25 ? "(Strong)" : adx > 20 ? "(Moderate)" : "(Weak)"} |

**Interpretation:** ${interpretation}`;
}

// ---------- Analyst Consensus ----------

function generateAnalystConsensus(data: StockData): string {
  const recs = data.recommendations;
  if (!recs || recs.length === 0) {
    return `## 7. Analyst Consensus\n\n> No analyst recommendation data available.`;
  }

  const latest = recs[0]!;
  const total =
    latest.strongBuy +
    latest.buy +
    latest.hold +
    latest.sell +
    latest.strongSell;

  const weightedScore =
    total > 0
      ? (latest.strongBuy * 5 +
          latest.buy * 4 +
          latest.hold * 3 +
          latest.sell * 2 +
          latest.strongSell * 1) /
        total
      : 0;

  const consensusLabel =
    weightedScore >= 4.5
      ? "Strong Buy"
      : weightedScore >= 3.5
        ? "Buy"
        : weightedScore >= 2.5
          ? "Hold"
          : weightedScore >= 1.5
            ? "Sell"
            : "Strong Sell";

  // Pie chart for current consensus
  let pieChart = `
\`\`\`mermaid
pie title "Analyst Recommendations (${latest.period})"
    "Strong Buy" : ${latest.strongBuy}
    "Buy" : ${latest.buy}
    "Hold" : ${latest.hold}
    "Sell" : ${latest.sell}
    "Strong Sell" : ${latest.strongSell}
\`\`\``;

  // Trend chart (stacked-like using multiple bars)
  let trendChart = "";
  if (recs.length >= 3) {
    const recent = recs.slice(0, 6).reverse();
    const labels = recent.map((r) => `"${r.period.slice(0, 7)}"`);
    const buyData = recent.map((r) => r.strongBuy + r.buy);
    const holdData = recent.map((r) => r.hold);
    const sellData = recent.map((r) => r.sell + r.strongSell);

    trendChart = `
### Recommendation Trend

\`\`\`mermaid
xychart-beta
    title "Analyst Recommendation Trend"
    x-axis [${labels.join(", ")}]
    y-axis "Number of Analysts" 0 --> ${Math.ceil(Math.max(...buyData, ...holdData, ...sellData) * 1.3)}
    bar [${buyData.join(", ")}]
    line [${holdData.join(", ")}]
\`\`\`

> Bar = Buy+Strong Buy | Line = Hold

| Period | Strong Buy | Buy | Hold | Sell | Strong Sell |
|--------|-----------|-----|------|------|-------------|
${recent
  .reverse()
  .map(
    (r) =>
      `| ${r.period} | ${r.strongBuy} | ${r.buy} | ${r.hold} | ${r.sell} | ${r.strongSell} |`
  )
  .join("\n")}`;
  }

  return `## 7. Analyst Consensus

### Current Consensus: ${consensusLabel} (Score: ${weightedScore.toFixed(2)}/5.00)

**Period:** ${latest.period} | **Total Analysts:** ${total}
${pieChart}

| Rating | Count | Pct |
|--------|-------|-----|
| **Strong Buy** | ${latest.strongBuy} | ${total > 0 ? ((latest.strongBuy / total) * 100).toFixed(1) : 0}% |
| **Buy** | ${latest.buy} | ${total > 0 ? ((latest.buy / total) * 100).toFixed(1) : 0}% |
| **Hold** | ${latest.hold} | ${total > 0 ? ((latest.hold / total) * 100).toFixed(1) : 0}% |
| **Sell** | ${latest.sell} | ${total > 0 ? ((latest.sell / total) * 100).toFixed(1) : 0}% |
| **Strong Sell** | ${latest.strongSell} | ${total > 0 ? ((latest.strongSell / total) * 100).toFixed(1) : 0}% |
${trendChart}`;
}

// ---------- Recent News ----------

function generateRecentNews(data: StockData): string {
  const news = data.news;
  if (!news || news.length === 0) {
    return `## 8. Recent News\n\n> No recent news available.`;
  }

  const sorted = [...news].sort((a, b) => b.datetime - a.datetime).slice(0, 10);

  let table =
    "| Date | Headline | Source |\n|------|----------|--------|\n";
  for (const item of sorted) {
    const date = formatDate(item.datetime);
    const headline = item.headline.replace(/\|/g, "-");
    table += `| ${date} | [${headline}](${item.url}) | ${item.source} |\n`;
  }

  return `## 8. Recent News (Last 30 Days)

${table}`;
}

// ---------- Peer Comparison ----------

function generatePeerComparison(data: StockData): string {
  if (!data.peers || data.peers.length === 0 || data.peerData.size === 0) {
    return `## 9. Peer Comparison\n\n> No peer data available for comparison.`;
  }

  let table =
    "| Symbol | Price | Market Cap | P/E | P/B | ROE | Debt/Equity |\n";
  table +=
    "|--------|-------|-----------|-----|-----|-----|-------------|\n";

  // Target row
  table += `| **${data.symbol}** ⬅️ | ${formatPrice(data.quote?.c)} | ${formatMarketCap(data.profile?.marketCapitalization)} | ${formatNum(m(data.metrics, "peBasicExclExtraTTM"))} | ${formatNum(m(data.metrics, "pbAnnual"))} | ${formatNum(m(data.metrics, "roeTTM"))} | ${formatNum(m(data.metrics, "totalDebt/totalEquityAnnual"))} |\n`;

  for (const [symbol, pd] of data.peerData) {
    table += `| ${symbol} | ${formatPrice(pd.quote?.c)} | N/A | ${formatNum(m(pd.metrics, "peBasicExclExtraTTM"))} | ${formatNum(m(pd.metrics, "pbAnnual"))} | ${formatNum(m(pd.metrics, "roeTTM"))} | ${formatNum(m(pd.metrics, "totalDebt/totalEquityAnnual"))} |\n`;
  }

  // P/E comparison chart
  const peSymbols: string[] = [data.symbol];
  const peValues: number[] = [m(data.metrics, "peBasicExclExtraTTM") ?? 0];
  for (const [symbol, pd] of data.peerData) {
    const pe = m(pd.metrics, "peBasicExclExtraTTM");
    if (pe != null && pe > 0 && pe < 500) {
      peSymbols.push(symbol);
      peValues.push(pe);
    }
  }

  let peChart = "";
  if (peSymbols.length >= 2) {
    peChart = `
### P/E Ratio Comparison

\`\`\`mermaid
xychart-beta
    title "P/E Ratio Comparison"
    x-axis [${peSymbols.map((s) => `"${s}"`).join(", ")}]
    y-axis "P/E Ratio" 0 --> ${Math.ceil(Math.max(...peValues) * 1.3)}
    bar [${peValues.join(", ")}]
\`\`\``;
  }

  // ROE comparison chart
  const roeSymbols: string[] = [data.symbol];
  const roeValues: number[] = [
    Math.max(0, m(data.metrics, "roeTTM") ?? 0),
  ];
  for (const [symbol, pd] of data.peerData) {
    const roe = m(pd.metrics, "roeTTM");
    if (roe != null && roe > 0) {
      roeSymbols.push(symbol);
      roeValues.push(roe);
    }
  }

  let roeChart = "";
  if (roeSymbols.length >= 2) {
    roeChart = `
### ROE Comparison

\`\`\`mermaid
xychart-beta
    title "Return on Equity (%)"
    x-axis [${roeSymbols.map((s) => `"${s}"`).join(", ")}]
    y-axis "ROE (%)" 0 --> ${Math.ceil(Math.max(...roeValues) * 1.2)}
    bar [${roeValues.map((v) => v.toFixed(2)).join(", ")}]
\`\`\``;
  }

  return `## 9. Peer Comparison

${table}
${peChart}
${roeChart}`;
}

// ---------- Risk Assessment ----------

function generateRiskAssessment(data: StockData): string {
  const met = data.metrics;
  const tech = data.technicals;
  const recs = data.recommendations;

  const risks: string[] = [];
  let riskScore = 5;

  const beta = m(met, "beta");
  if (beta != null) {
    if (beta > 1.5) {
      riskScore += 1.5;
      risks.push(
        `**High Volatility:** Beta of ${formatNum(beta)} indicates significantly higher volatility than the market`
      );
    } else if (beta > 1.2) {
      riskScore += 0.5;
      risks.push(
        `**Moderate Volatility:** Beta of ${formatNum(beta)} suggests above-average market sensitivity`
      );
    } else if (beta < 0.8) {
      riskScore -= 1;
      risks.push(
        `**Low Volatility:** Beta of ${formatNum(beta)} indicates lower sensitivity to market movements`
      );
    }
  }

  const debtEquity = m(met, "totalDebt/totalEquityAnnual");
  if (debtEquity != null) {
    if (debtEquity > 2) {
      riskScore += 1.5;
      risks.push(
        `**High Leverage:** Debt/Equity ratio of ${formatNum(debtEquity)} is elevated`
      );
    } else if (debtEquity > 1) {
      riskScore += 0.5;
      risks.push(
        `**Moderate Leverage:** Debt/Equity ratio of ${formatNum(debtEquity)}`
      );
    } else {
      riskScore -= 0.5;
      risks.push(
        `**Low Leverage:** Debt/Equity ratio of ${formatNum(debtEquity)} indicates conservative capital structure`
      );
    }
  }

  const high52 = m(met, "52WeekHigh");
  const low52 = m(met, "52WeekLow");
  if (high52 != null && low52 != null && data.quote?.c) {
    const nearHigh = data.quote.c / high52 > 0.95;
    const nearLow = data.quote.c / low52 < 1.1;
    if (nearHigh) {
      riskScore += 0.5;
      risks.push(
        "**Near 52-Week High:** Current price is within 5% of 52-week high"
      );
    }
    if (nearLow) {
      riskScore += 1;
      risks.push(
        "**Near 52-Week Low:** Current price is near 52-week low, could indicate underlying problems or a buying opportunity"
      );
    }
  }

  if (recs && recs.length > 0) {
    const latest = recs[0]!;
    const total =
      latest.strongBuy +
      latest.buy +
      latest.hold +
      latest.sell +
      latest.strongSell;
    const sellRatio =
      total > 0 ? (latest.sell + latest.strongSell) / total : 0;
    if (sellRatio > 0.3) {
      riskScore += 1;
      risks.push(
        `**Bearish Analyst Sentiment:** ${(sellRatio * 100).toFixed(0)}% of analysts rate as Sell or Strong Sell`
      );
    } else if (sellRatio < 0.1) {
      riskScore -= 0.5;
      risks.push(
        `**Bullish Analyst Sentiment:** Very few sell ratings among analysts`
      );
    }
  }

  if (tech) {
    const signal = tech.technicalAnalysis.signal.toUpperCase();
    if (signal === "SELL") {
      riskScore += 1;
      risks.push(
        "**Bearish Technical Signal:** Technical indicators are predominantly bearish"
      );
    } else if (signal === "BUY") {
      riskScore -= 0.5;
      risks.push(
        "**Bullish Technical Signal:** Technical indicators are predominantly bullish"
      );
    }
  }

  const revGrowth = m(met, "revenueGrowthTTMYoy");
  if (revGrowth != null && revGrowth < 0) {
    riskScore += 1;
    risks.push(
      `**Declining Revenue:** Revenue declined ${formatPercent(revGrowth)} year-over-year`
    );
  }

  riskScore = Math.max(1, Math.min(10, Math.round(riskScore)));
  const riskLevel =
    riskScore <= 3
      ? "🟢 Low"
      : riskScore <= 6
        ? "🟡 Moderate"
        : "🔴 High";

  // Risk gauge visualization
  const gaugePos = riskScore;
  const gauge = `\`\`\`
Risk Gauge:  1    2    3    4    5    6    7    8    9    10
             ${Array.from({ length: 10 }, (_, i) => (i + 1 === gaugePos ? "▲" : "─")).join("────")}
             |◄── Low ──►|◄── Moderate ──►|◄──── High ────►|
\`\`\``;

  return `## 10. Risk Assessment

### Overall Risk: ${riskLevel} (${riskScore}/10)

${gauge}

${risks.map((r) => `- ${r}`).join("\n")}`;
}

// ---------- Summary ----------

function generateSummary(data: StockData): string {
  const met = data.metrics;
  const recs = data.recommendations;
  const tech = data.technicals;

  let rating = 3.0;
  const bullPoints: string[] = [];
  const bearPoints: string[] = [];

  if (recs && recs.length > 0) {
    const latest = recs[0]!;
    const total =
      latest.strongBuy +
      latest.buy +
      latest.hold +
      latest.sell +
      latest.strongSell;
    const buyRatio = total > 0 ? (latest.strongBuy + latest.buy) / total : 0;
    if (buyRatio > 0.6) {
      rating += 0.5;
      bullPoints.push(
        `Strong analyst consensus with ${(buyRatio * 100).toFixed(0)}% buy/strong-buy ratings`
      );
    }
    const sellRatio =
      total > 0 ? (latest.sell + latest.strongSell) / total : 0;
    if (sellRatio > 0.3) {
      rating -= 0.5;
      bearPoints.push(
        `High analyst sell ratio at ${(sellRatio * 100).toFixed(0)}%`
      );
    }
  }

  const roe = m(met, "roeTTM");
  const de = m(met, "totalDebt/totalEquityAnnual");
  if (roe != null && roe > 15 && de != null && de < 1) {
    rating += 0.5;
    bullPoints.push(
      `Strong fundamentals: ROE ${formatNum(roe)}% with low debt (D/E: ${formatNum(de)})`
    );
  }
  if (roe != null && roe > 20) {
    bullPoints.push(
      `Exceptional ROE of ${formatNum(roe)}% indicates strong competitive advantage`
    );
  }
  if (de != null && de > 2) {
    rating -= 0.5;
    bearPoints.push(
      `High debt-to-equity ratio of ${formatNum(de)} increases financial risk`
    );
  }

  if (tech) {
    const signal = tech.technicalAnalysis.signal.toUpperCase();
    if (signal === "BUY") {
      rating += 0.5;
      bullPoints.push("Technical indicators are predominantly bullish");
    } else if (signal === "SELL") {
      rating -= 0.5;
      bearPoints.push("Technical indicators are predominantly bearish");
    }
  }

  const revGrowth = m(met, "revenueGrowthTTMYoy");
  if (revGrowth != null && revGrowth < 0) {
    rating -= 0.5;
    bearPoints.push(
      `Revenue declining at ${formatPercent(revGrowth)} year-over-year`
    );
  }
  if (revGrowth != null && revGrowth > 15) {
    rating += 0.25;
    bullPoints.push(
      `Strong revenue growth of ${formatPercent(revGrowth)} year-over-year`
    );
  }

  const grossMargin = m(met, "grossMarginTTM");
  if (grossMargin != null && grossMargin > 50) {
    bullPoints.push(
      `High gross margin of ${formatPercent(grossMargin)} suggests strong pricing power`
    );
  }
  const netMargin = m(met, "netProfitMarginTTM");
  if (netMargin != null && netMargin < 5 && netMargin > 0) {
    bearPoints.push(`Thin net profit margin of ${formatPercent(netMargin)}`);
  }
  if (netMargin != null && netMargin < 0) {
    rating -= 0.5;
    bearPoints.push(
      `Company is currently unprofitable (net margin: ${formatPercent(netMargin)})`
    );
  }

  rating = Math.max(1, Math.min(5, rating));
  const stars =
    "★".repeat(Math.round(rating)) + "☆".repeat(5 - Math.round(rating));

  const ratingLabel =
    rating >= 4.5
      ? "Strong Buy"
      : rating >= 3.5
        ? "Buy"
        : rating >= 2.5
          ? "Hold"
          : rating >= 1.5
            ? "Sell"
            : "Strong Sell";

  const name = data.profile?.name ?? data.symbol;
  const industry = data.profile?.finnhubIndustry ?? "its industry";
  let thesis = `${name} is a ${industry} company `;
  if (rating >= 3.5) {
    thesis += `showing positive signals across multiple dimensions. `;
    if (bullPoints.length > 0) thesis += bullPoints[0] + ". ";
    thesis += `The stock appears to offer a reasonable risk-reward profile for investors looking for exposure to the ${industry} sector.`;
  } else if (rating >= 2.5) {
    thesis += `with a mixed outlook. While some metrics are favorable, there are notable concerns that warrant attention. `;
    thesis += `Investors should carefully weigh the bull and bear cases before making a decision.`;
  } else {
    thesis += `facing headwinds on multiple fronts. `;
    if (bearPoints.length > 0) thesis += bearPoints[0] + ". ";
    thesis += `Caution is advised, and investors may want to wait for improving fundamentals before considering a position.`;
  }

  // Rating gauge
  const ratingGauge = `\`\`\`
Rating:  ${stars}  ${ratingLabel}  (${rating.toFixed(1)}/5.0)
         |  1  |  2  |  3  |  4  |  5  |
         |Sell |     |Hold |     | Buy |
\`\`\``;

  return `## 11. Summary & Overall Rating

${ratingGauge}

### Bull Case 🟢
${bullPoints.length > 0 ? bullPoints.slice(0, 4).map((p) => `- ${p}`).join("\n") : "- No strong bullish signals identified"}

### Bear Case 🔴
${bearPoints.length > 0 ? bearPoints.slice(0, 4).map((p) => `- ${p}`).join("\n") : "- No significant bearish signals identified"}

### Investment Thesis
${thesis}

---

*Disclaimer: This report is generated automatically based on publicly available data and should not be considered as financial advice. Always conduct your own research and consult with a qualified financial advisor before making investment decisions.*`;
}

// ============================================================================
// Section 7: File Output
// ============================================================================

async function saveReport(symbol: string, report: string): Promise<string> {
  const dir = join(import.meta.dirname ?? ".", "reports");
  await mkdir(dir, { recursive: true });
  const date = new Date().toISOString().split("T")[0];
  const filename = `${symbol}-analysis-${date}.md`;
  const filepath = join(dir, filename);
  await writeFile(filepath, report, "utf-8");
  return filepath;
}

// ============================================================================
// Section 8: Main Entry Point
// ============================================================================

async function main() {
  const symbol = process.argv[2]?.toUpperCase();

  if (!symbol) {
    console.error(
      `\n${c.red}Usage: npx tsx stock-analyzer.ts <SYMBOL>${c.reset}`
    );
    console.error(
      `${c.gray}Example: npx tsx stock-analyzer.ts AAPL${c.reset}\n`
    );
    process.exit(1);
  }

  if (!API_KEY) {
    console.error(
      `\n${c.red}Error: FINNHUB_API_KEY environment variable is not set.${c.reset}`
    );
    console.error(
      `${c.gray}Get your free API key at: https://finnhub.io/register${c.reset}`
    );
    console.error(
      `${c.gray}Usage: FINNHUB_API_KEY=your_key npx tsx stock-analyzer.ts ${symbol}${c.reset}\n`
    );
    process.exit(1);
  }

  console.log(
    `\n${c.bright}${c.blue}╔══════════════════════════════════════╗${c.reset}`
  );
  console.log(
    `${c.bright}${c.blue}║     Stock Deep Analysis Tool         ║${c.reset}`
  );
  console.log(
    `${c.bright}${c.blue}╚══════════════════════════════════════╝${c.reset}\n`
  );

  try {
    const data = await fetchStockData(symbol);

    progress("Generating analysis report...");
    const report = generateReport(data);

    const filepath = await saveReport(symbol, report);
    success(`Report saved to: ${filepath}`);

    // Console summary
    console.log(`\n${c.bright}═══ Quick Summary ═══${c.reset}`);
    console.log(`  Stock:  ${data.profile?.name} (${symbol})`);
    console.log(
      `  Price:  ${formatPrice(data.quote?.c)} (${data.quote ? formatPercent(data.quote.dp) : "N/A"})`
    );
    console.log(
      `  MCap:   ${formatMarketCap(data.profile?.marketCapitalization)}`
    );

    if (data.recommendations && data.recommendations.length > 0) {
      const r = data.recommendations[0]!;
      const total = r.strongBuy + r.buy + r.hold + r.sell + r.strongSell;
      const buyPct =
        total > 0
          ? (((r.strongBuy + r.buy) / total) * 100).toFixed(0)
          : "N/A";
      console.log(
        `  Analyst: ${buyPct}% Buy | ${r.hold} Hold | ${r.sell + r.strongSell} Sell`
      );
    }

    if (data.technicals) {
      const signal = data.technicals.technicalAnalysis.signal.toUpperCase();
      const emoji = signal === "BUY" ? "🟢" : signal === "SELL" ? "🔴" : "🟡";
      console.log(`  Tech:   ${emoji} ${signal}`);
    }

    console.log(`\n${c.gray}Full report: ${filepath}${c.reset}\n`);
  } catch (err) {
    console.error(
      `\n${c.red}Error: ${(err as Error).message}${c.reset}\n`
    );
    process.exit(1);
  }
}

main();
