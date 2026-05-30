import http from 'k6/http';
import { sleep } from 'k6';

export const options = {
  vus: 100,
  duration: '2m',
};

const productos = [
  {
    menuItemId: "5bbf3b0b-0905-4b1e-b3ce-5917b2579721",
    menuItemName: "Pollo a la plancha",
    unitPrice: 45.00
  },
  {
    menuItemId: "710701bc-2a7f-4449-8610-15b9f098e807",
    menuItemName: "Pasta Carbonara",
    unitPrice: 35.00
  },
  {
    menuItemId: "ceb1f4be-ddd4-4316-9228-32dc3385fc6b",
    menuItemName: "Filete de res",
    unitPrice: 75.00
  },
  {
    menuItemId: "7c5412e2-9fc9-4cdc-af69-33809606f9ce",
    menuItemName: "Agua pura",
    unitPrice: 8.00
  },
  {
    menuItemId: "6457b6ea-8268-419b-9c98-6351520d5544",
    menuItemName: "Jugo natural",
    unitPrice: 15.00
  }
];

export default function () {

  const producto =
    productos[Math.floor(Math.random() * productos.length)];

  const payload = JSON.stringify({
    customerId: "550e8400-e29b-41d4-a716-446655440000",
    items: [
      {
        menuItemId: producto.menuItemId,
        menuItemName: producto.menuItemName,
        quantity: Math.floor(Math.random() * 3) + 1,
        unitPrice: producto.unitPrice
      }
    ]
  });

  const params = {
    headers: {
      'Content-Type': 'application/json',
      'Idempotency-Key': `k6-${__VU}-${__ITER}-${Date.now()}`
    }
  };

  http.post(
    'http://localhost:8082/api/v1/orders',
    payload,
    params
  );

  sleep(1);
}