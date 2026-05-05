  for i in $(seq 1 50); do
    echo "run $i"
    VIS_ENABLE=never go test ./kvraft1 \
      -run TestPersistPartitionUnreliableLinearizable4B \
      -count=1 || break
  done
