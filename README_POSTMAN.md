postman request POST 'http://localhost:8080/payments' \
--header 'X-Correlation-ID: 123456789' \
--header 'Content-Type: application/json' \
--body '{
"userId": 101,
"amount": 9999.00
}'