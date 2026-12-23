import { parseBigIntStrict, parseExactJson } from './bigint-json.js';
import { MarketMetadata, NetworkName } from './types.js';

export const GATEWAY_ENDPOINTS: Record<
  Exclude<NetworkName, 'local'>,
  { readonly catalogUrl: string; readonly wsUrl: string }
> = {
  mainnet: {
    catalogUrl: 'https://api.mainnet.kuru.io/api/v1/markets?status=active',
    wsUrl: 'wss://gateway.mainnet.kuru.io/ws'
  },
  testnet: {
    catalogUrl: 'https://api.testnet.kuru.io/api/v1/markets?status=active',
    wsUrl: 'wss://gateway.testnet.kuru.io/ws'
  }
};

export interface CatalogResponse {
  readonly markets: readonly MarketMetadata[];
  readonly sourceUrl: string;
  readonly fetchedAtIso: string;
}

function extractTokenInfo(
  raw: unknown,
  fallbackSymbol: string,
  fallbackDecimals: number
): { symbol: string; decimals: number } {
  if (raw && typeof raw === 'object') {
    const t = raw as Record<string, unknown>;
    const sym = typeof t['symbol'] === 'string' ? t['symbol'] : fallbackSymbol;
    const dec = Number(t['decimals'] ?? fallbackDecimals);
    return { symbol: sym, decimals: Number.isFinite(dec) ? dec : fallbackDecimals };
  }
  return { symbol: fallbackSymbol, decimals: fallbackDecimals };
}

function normalizeMarketRecord(raw: unknown): MarketMetadata | null {
  if (!raw || typeof raw !== 'object') return null;
  const r = raw as Record<string, unknown>;
  const address =
    typeof r['marketAddress'] === 'string'
      ? r['marketAddress']
      : typeof r['address'] === 'string'
        ? r['address']
        : null;
  if (!address) return null;

  const baseTok = extractTokenInfo(
    r['baseToken'],
    typeof r['baseAsset'] === 'string'
      ? r['baseAsset']
      : typeof r['baseTokenSymbol'] === 'string'
        ? r['baseTokenSymbol']
        : 'BASE',
    Number(r['baseDecimals'] ?? 18)
  );
  const quoteTok = extractTokenInfo(
    r['quoteToken'],
    typeof r['quoteAsset'] === 'string'
      ? r['quoteAsset']
      : typeof r['quoteTokenSymbol'] === 'string'
        ? r['quoteTokenSymbol']
        : 'QUOTE',
    Number(r['quoteDecimals'] ?? 6)
  );

  const symbol =
    typeof r['symbol'] === 'string'
      ? r['symbol']
      : typeof r['pair'] === 'string'
        ? r['pair']
        : `${baseTok.symbol}${quoteTok.symbol}`;

  const pricePrecision = Number(r['pricePrecision'] ?? 8);
  const sizePrecision = Number(r['sizePrecision'] ?? 8);
  const tickSizeRaw = r['tickSize'] ?? '1';
  let tickSize = 1n;
  try {
    tickSize = parseBigIntStrict(tickSizeRaw, 'tickSize');
  } catch {
    tickSize = 1n;
  }

  return {
    address: address.toLowerCase(),
    symbol,
    baseAsset: baseTok.symbol,
    quoteAsset: quoteTok.symbol,
    baseDecimals: baseTok.decimals,
    quoteDecimals: quoteTok.decimals,
    pricePrecision: Number.isFinite(pricePrecision) ? pricePrecision : 8,
    sizePrecision: Number.isFinite(sizePrecision) ? sizePrecision : 8,
    tickSize,
    status: typeof r['status'] === 'string' ? r['status'] : 'active'
  };
}

export async function fetchActiveMarkets(
  network: Exclude<NetworkName, 'local'>,
  timeoutMs = 10_000
): Promise<CatalogResponse> {
  const { catalogUrl } = GATEWAY_ENDPOINTS[network];
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const res = await fetch(catalogUrl, {
      method: 'GET',
      headers: { Accept: 'application/json' },
      signal: controller.signal
    });
    if (!res.ok) {
      throw new Error(`Catalog HTTP ${res.status} from ${catalogUrl}`);
    }
    const text = await res.text();
    const parsed = parseExactJson(text);
    const list: unknown[] = Array.isArray(parsed)
      ? parsed
      : parsed && typeof parsed === 'object'
        ? ((parsed as Record<string, unknown>)['markets'] ??
            (parsed as Record<string, unknown>)['data'] ??
            []) as unknown[]
        : [];
    if (!Array.isArray(list)) {
      throw new Error(`Unexpected catalog payload shape from ${catalogUrl}`);
    }
    const markets: MarketMetadata[] = [];
    for (const item of list) {
      const m = normalizeMarketRecord(item);
      if (m) markets.push(m);
    }
    return {
      markets,
      sourceUrl: catalogUrl,
      fetchedAtIso: new Date().toISOString()
    };
  } finally {
    clearTimeout(timer);
  }
}

function normalizeSymbolKey(s: string): string {
  return s.toLowerCase().replace(/[^a-z0-9]/g, '');
}

export function findMarket(
  markets: readonly MarketMetadata[],
  query: string
): MarketMetadata | undefined {
  const qRaw = query.trim().toLowerCase();
  const qNorm = normalizeSymbolKey(query);
  return markets.find((m) => {
    if (m.address.toLowerCase() === qRaw) return true;
    if (m.symbol.toLowerCase() === qRaw) return true;
    if (normalizeSymbolKey(m.symbol) === qNorm) return true;
    if (normalizeSymbolKey(`${m.baseAsset}${m.quoteAsset}`) === qNorm) return true;
    return false;
  });
}
