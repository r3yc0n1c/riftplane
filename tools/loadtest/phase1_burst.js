import http from 'k6/http';
import { check } from 'k6';
import { Counter, Trend } from 'k6/metrics';
import exec from 'k6/execution';

const BASE_URL = __ENV.GATEWAY_URL || 'http://127.0.0.1:8080';
const TENANT_ID = __ENV.TENANT_ID || 'proof-phase1';
const PDF_SIZE_BYTES = 200 * 1024; // 200 KiB
const SUMMARY_PATH = __ENV.SUMMARY_PATH || '';

const acceptedRequests = new Counter('accepted_requests');
const shedRequests = new Counter('shed_requests');
const unexpectedErrors = new Counter('unexpected_errors');
const acceptedDuration = new Trend('accepted_duration', true);

function buildSyntheticPDF(targetBytes) {
  const header = '%PDF-1.4\n1 0 obj << /Type /Catalog /Pages 2 0 R >> endobj\n' +
    '2 0 obj << /Type /Pages /Kids [3 0 R] /Count 1 >> endobj\n' +
    '3 0 obj << /Type /Page /Parent 2 0 R /Resources << /Font << /F1 4 0 R >> >> /MediaBox [0 0 612 792] >> endobj\n' +
    '4 0 obj << /Type /Font /Subtype /Type1 /BaseFont /Helvetica /ToUnicode 5 0 R >> endobj\n' +
    '5 0 obj << /Length 10 >> stream\n/CMap 0\nendstream endobj\n';
  const trailer = '\ntrailer << /Root 1 0 R >>\n%%EOF\n';
  const padLen = Math.max(0, targetBytes - header.length - trailer.length);
  const pad = '%' + 'A'.repeat(Math.max(0, padLen - 1));
  return header + pad + trailer;
}

const pdfPayload = http.file(buildSyntheticPDF(PDF_SIZE_BYTES), 'invoice.pdf', 'application/pdf');

export const options = {
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)'],
  scenarios: {
    phase1_burst: {
      executor: 'ramping-arrival-rate',
      startRate: 10,
      timeUnit: '1s',
      preAllocatedVUs: 40,
      maxVUs: 250,
      stages: [
        { duration: '30s', target: 10 },  // warmup: stabilize AIMD RTT_min
        { duration: '1s', target: 100 },  // step to 10x burst
        { duration: '59s', target: 100 }, // sustained spike (with 50ms DB delay)
        { duration: '1s', target: 50 },   // post-spike recovery window
        { duration: '29s', target: 50 },  // sustained recovery load: AIMD additive increase above 4
      ],
    },
  },
  thresholds: {
    unexpected_errors: ['count==0'],
  },
};

export default function () {
  const idemKey = `${TENANT_ID}-${exec.scenario.iterationInTest}-${Date.now()}`;
  const res = http.post(
    `${BASE_URL}/v1/documents`,
    {
      tenant_id: TENANT_ID,
      idempotency_key: idemKey,
      doc_type: 'GST_INVOICE',
      file: pdfPayload,
    },
    {
      timeout: '10s',
      responseCallback: http.expectedStatuses(200, 202, 429),
    }
  );

  if (res.status === 200 || res.status === 202) {
    acceptedRequests.add(1);
    acceptedDuration.add(res.timings.duration);
  } else if (res.status === 429) {
    shedRequests.add(1);
  } else {
    unexpectedErrors.add(1);
  }

  check(res, {
    'status is 200/202/429': (r) => r.status === 200 || r.status === 202 || r.status === 429,
  });
}

export function handleSummary(data) {
  const summary = {
    tenant_id: TENANT_ID,
    accepted: data.metrics.accepted_requests ? data.metrics.accepted_requests.values.count : 0,
    shed_429: data.metrics.shed_requests ? data.metrics.shed_requests.values.count : 0,
    unexpected_errors: data.metrics.unexpected_errors ? data.metrics.unexpected_errors.values.count : 0,
    accepted_p99_ms: data.metrics.accepted_duration ? data.metrics.accepted_duration.values['p(99)'] : 0,
    accepted_p95_ms: data.metrics.accepted_duration ? data.metrics.accepted_duration.values['p(95)'] : 0,
    accepted_avg_ms: data.metrics.accepted_duration ? data.metrics.accepted_duration.values.avg : 0,
    http_reqs_total: data.metrics.http_reqs ? data.metrics.http_reqs.values.count : 0,
  };
  const json = JSON.stringify(summary, null, 2) + '\n';
  if (SUMMARY_PATH) {
    return { [SUMMARY_PATH]: json, stdout: json };
  }
  return { stdout: json };
}
