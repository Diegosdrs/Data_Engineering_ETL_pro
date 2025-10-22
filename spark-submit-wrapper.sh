#!/bin/bash
# Wrapper pour exécuter spark-submit dans le conteneur spark-master

docker exec spark_master /opt/spark/bin/spark-submit "$@"