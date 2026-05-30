import http from 'k6/http';
import { sleep } from 'k6';

export const options = {
  vus: 100,
  duration: '2m',
};

export default function () {
  const payload = JSON.stringify({
    customerId: "550e8400-e29b-41d4-a716-446655440000",
    items: [
      {
        menuItemId: "5bbf3b0b-0905-4b1e-b3ce-5917b2579721",
        menuItemName: "Pollo a la plancha",
        quantity: 1,
        unitPrice: 45.00
      }
    ]
  });

  const params = {
    headers: {
      'Content-Type': 'application/json',
      'Idempotency-Key': `k6-${__VU}-${__ITER}-${Date.now()}`
    }
  };

  http.post('http://localhost:8082/api/v1/orders', payload, params);
  sleep(1);
}