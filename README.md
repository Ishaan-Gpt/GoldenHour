# Golden Hour

Two-wheeler crash → verified → ambulance, trauma centre and family, in about 12 seconds.
A real-time pipeline on [Condense](https://www.condense.io) for Configure 2026.

> Work in progress for the 29 Nov 2026 deadline. The full README (deploy guide, results, demo video,
> write-up and declarations) is being written now.

![Architecture](docs/architecture.svg)

- `golden/`: detector, verifier, dispatcher and the simulated city (pure logic, no Kafka)
- `stages/`: the five Condense applications (one image, `MODE` picks the role)
- `common/kafka_io.py`: Kafka plumbing (env-configured, SASL/SCRAM, at-least-once, state rebuild)
- `tests/`: `python -m unittest discover -s tests`
- `bench/benchmark.py`: offline benchmark against the simulator's ground truth
- `scripts/chaos_test.py`: kill -9 stages mid-crash on a real Kafka and audit the outcome

All data is simulated. MIT licensed.
