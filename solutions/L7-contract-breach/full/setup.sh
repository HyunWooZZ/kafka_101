# L7-1: set the compatibility of game.events-value to FULL.
make schema-registry
curl -sSf -X PUT -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  --data '{"compatibility": "FULL"}' http://localhost:30081/config/game.events-value
