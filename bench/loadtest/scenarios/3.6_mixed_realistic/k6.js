// 60% hit / 15% miss / 10% stale / 5% reval / 5% bypass / 3% vary / 2% error
// Fixed metric: tracks both "hit_rate" (X-Cache == HIT only) and
// "cache_served_rate" (HIT + STALE + REVALIDATED) for fair comparison
// with Varnish, which counts grace-served responses as HIT.
import http from 'k6/http';
import { check } from 'k6';
import { Rate } from 'k6/metrics';
const hitRate = new Rate('hit_rate');
const cacheServedRate = new Rate('cache_served_rate');
const base = __ENV.BASE_URL || 'http://bouine:8080';
// DURATION overrides the 300 s of the nightly §3.6 run. The PGO capture
// passes 90 s; §5.6.a and §5.6.b pass 90 s and 120 s.
const duration = __ENV.DURATION || '300s';
const PATHS = [
  ...Array(60).fill('/hit'),
  ...Array(15).fill('/miss'),
  ...Array(10).fill('/stale'),
  ...Array(5).fill('/revalidate'),
  ...Array(5).fill('/bypass'),
  ...Array(3).fill('/vary'),
  ...Array(2).fill('/error'),
];
export const options = {
  scenarios: { mixed: { executor:'constant-arrival-rate', rate:10000, timeUnit:'1s',
    duration:duration, preAllocatedVUs:3000, maxVUs:15000 } },
  thresholds: { http_req_failed: ['rate<0.03'] },
};
export default function() {
  const path = PATHS[Math.floor(Math.random() * PATHS.length)];
  const res = http.get(`${base}${path}`, { timeout: '5s' });
  check(res, { '2xx': r => r.status < 300 || r.status === 503 });
  const xCache = res.headers['X-Cache'] || '';
  hitRate.add(xCache === 'HIT');
  cacheServedRate.add(xCache === 'HIT' || xCache === 'STALE' || xCache === 'REVALIDATED');
}
