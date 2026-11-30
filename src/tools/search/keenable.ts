import { DynamicStructuredTool } from '@langchain/core/tools';
import { z } from 'zod';
import { formatToolResult, parseSearchResults } from '../types.js';
import { fetchWithDeadline } from '../../utils/http.js';
import { logger } from '../../utils/logger.js';

const KEENABLE_SEARCH_URL = 'https://api.keenable.ai/v1/search';
const MAX_RESULTS = 5;

interface KeenableSearchResponse {
  results?: { title?: string; url?: string; snippet?: string; published_at?: string }[];
}

// `realtime` is Keenable's low-latency mode; results come back as
// { results: [{ title, url, snippet }] }, which parseSearchResults already reads.
export async function keenableWebSearch(query: string, apiKey: string): Promise<string> {
  const response = await fetchWithDeadline(KEENABLE_SEARCH_URL, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'X-API-Key': apiKey },
    body: JSON.stringify({ query, mode: 'realtime', max_results: MAX_RESULTS }),
  });
  if (!response.ok) {
    const body = (await response.text()).slice(0, 300);
    throw new Error(`HTTP ${response.status}${body ? `: ${body}` : ''}`);
  }
  const data = (await response.json()) as KeenableSearchResponse;
  const results = (data.results ?? []).slice(0, MAX_RESULTS).map((r) => ({
    title: r.title ?? '',
    url: r.url ?? '',
    content: r.snippet ?? '',
    ...(r.published_at ? { published_date: r.published_at } : {}),
  }));
  const { parsed, urls } = parseSearchResults({ results });
  return formatToolResult(parsed, urls);
}

export const keenableSearch = new DynamicStructuredTool({
  name: 'web_search',
  description:
    'Search the web for current information on any topic. Returns relevant search results with URLs and content snippets.',
  schema: z.object({
    query: z.string().describe('The search query to look up on the web'),
  }),
  func: async (input) => {
    try {
      return await keenableWebSearch(input.query, process.env.KEENABLE_API_KEY ?? '');
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      logger.error(`[Keenable API] error: ${message}`);
      throw new Error(`[Keenable API] ${message}`);
    }
  },
});
