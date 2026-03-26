#!/bin/bash

kafka-topics --bootstrap-server chronosmart-kafka:29092 --create --if-not-exists --topic order.submitted --partitions 1 --replication-factor 1
kafka-topics --bootstrap-server chronosmart-kafka:29092 --create --if-not-exists --topic inventory.reserved --partitions 1 --replication-factor 1
kafka-topics --bootstrap-server chronosmart-kafka:29092 --create --if-not-exists --topic inventory.rejected --partitions 1 --replication-factor 1
kafka-topics --bootstrap-server chronosmart-kafka:29092 --create --if-not-exists --topic payment.succeeded --partitions 1 --replication-factor 1
kafka-topics --bootstrap-server chronosmart-kafka:29092 --create --if-not-exists --topic payment.failed --partitions 1 --replication-factor 1
kafka-topics --bootstrap-server chronosmart-kafka:29092 --create --if-not-exists --topic notification.sent --partitions 1 --replication-factor 1