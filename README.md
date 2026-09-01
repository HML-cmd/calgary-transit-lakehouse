# Calgary Transit Lakehouse Pipeline

Streaming and batch data platform for Calgary Transit's GTFS Static and
GTFS-Realtime feeds, built around a Bronze/Silver/Gold lakehouse on Delta
Lake.

## Overview

The pipeline ingests GTFS Static schedules in batch and GTFS-Realtime
vehicle position and trip update feeds as a stream, normalizes both into a
multi-hop lakehouse, and publishes on-time performance and headway metrics.
Infrastructure runs on Azure under a fixed monthly budget, provisioned
through Infrastructure as Code and monitored with automated cost alerts.

## Project structure

To be documented once the repository layout is finalized.

## License

Apache License 2.0. See LICENSE.
