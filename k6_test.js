import http from 'k6/http';
import { check, sleep } from 'k6';

export const options = {
  stages: [
    { duration: '20s', target: 5 },   // Ramp up to 5 users
    { duration: '30s', target: 10 },  // Hold/ramp to 10 users
    { duration: '20s', target: 0 },   // Cool down
  ],
  thresholds: {
    http_req_failed: ['rate<0.10'],
    http_req_duration: ['p(95)<10000'],
  },
};

const paths = ['/', '/pricing', '/documentation', '/loan-calculator', '/login'];

export default function () {
  const path = paths[Math.floor(Math.random() * paths.length)];
  const res = http.get(`https://fexretail.com${path}`, {
    headers: {
      'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/122.0.0.0',
      'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
    },
    timeout: '20s',
  });

  check(res, {
    'status is 200': (r) => r.status === 200,
  });

  sleep(Math.random() + 1);
}
