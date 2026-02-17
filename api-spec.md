
# API Specification

## Environments

### Get available environments


**Request:**

GET http://localhost:8000/scen-gen/environments


**Response:**

```json
[
  {
    "id" : "acde070d-8c4c-4f0d-9d8a-162843c10333",
    "name" : "generic",
    "description" : "some description",
  },
  {
    "id" : "acde070d-8c4c-4f0d-9d8a-162843c10333",
    "name" : "cloud-native apps on k8s",
    "description" : "some description",
  }
]
```

---

## Alerts

### Get available alert streams


**Request:**

GET http://localhost:8000/scen-gen/environments/{id}/streams

**Response:**

```json
[
  {
    "id" : "550e8400-e29b-41d4-a716-446655440000",
    "name" : "generic",
    "description" : "sends a steady stream of alerts of various type of alerts on the environment"
  },
  {
    "id" : "440e8400-e29b-41d4-a716-446655440021",
    "name" : "recurring alerts",
    "description" : "sends a steady stream of alerts that recurr at a predictable interval"
  },
]
```


### Start or resume an alert stream in an environment

POST http://localhost:8000/scen-gen/environments/{id}/active-streams

```json
[
  {
    "id" : "550e8400-e29b-41d4-a716-446655440000",
  },
]
```


## Pause an alert stream in an environment

POST http://localhost:8000/scen-gen/environments/{id}/paused-streams

```json
[
  {
    "id" : "550e8400-e29b-41d4-a716-446655440000",
  },
]
```


## Stop an alert stream in an environment

DELETE http://localhost:8000/scen-gen/environments/{id}/active-streams

```json
[
  {
    "id" : "550e8400-e29b-41d4-a716-446655440000",
  },
]
```


---
## Response regimes

### Get available response regimes

**Request:**

GET http://localhost:8000/scen-gen/environments/{id}/regimes


**Response:**
```json
[
  {
    "id" : "550e8400-e29b-41d4-a716-446655440000",
    "name" : "manual",
    "description" : "acknowledge, suppress, and tickets manually"
  },
  {
    "id" : "440e8400-e29b-41d4-a716-446655440000",
    "name" : "policy driven",
    "description" : "auto respond to all alerts using policies"
  },
]
```


### Start or resume a response regime in an environment

POST http://localhost:8000/scen-gen/environments/{id}/active-regimes

```json
[
  {
    "id" : "550e8400-e29b-41d4-a716-446655440000",
  },
]
```

### Pause a response regime in an environment

POST http://localhost:8000/scen-gen/environments/{id}/paused-regimes

```json
[
  {
    "id" : "550e8400-e29b-41d4-a716-446655440000",
  },
]
```


### Stop a response regime in an environment

DELETE http://localhost:8000/scen-gen/environments/{id}/active-regimes

```json
[
  {
    "id" : "550e8400-e29b-41d4-a716-446655440000",
  },
]
```
