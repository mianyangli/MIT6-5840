  for i in $(seq 1 350); do
    echo "run $i"
    VIS_ENABLE=never go test ./kvraft1 \
      -run TestPersistConcurrent4B \
      -count=1 || break
  done
