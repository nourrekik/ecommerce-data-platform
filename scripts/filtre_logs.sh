#!/bin/sh
# Filtre le bruit d'Ivy/log4j dans la sortie des jobs Spark (usage : cmd 2>&1 | sh scripts_filtre_logs.sh)
grep -vE "^\s+(found|::|confs|---|\|)|ivy|artifacts|resolving|downloading|SUCCESSFUL|default\]|loading settings|Ivy Default|The jars|^\s*(org|io)\.|^\s*$|WARN|retrieving|modules|log4j|setLogLevel|^\s+com\.|^\s+(net|software)\."
