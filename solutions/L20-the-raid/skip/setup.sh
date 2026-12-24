# Wrong for L20-2: L8's skip variant loses poison instead of dead-lettering it.
bash solutions/L20-the-raid/final/setup.sh
rsync -a --exclude setup.sh "solutions/L8-poison-pill/skip/" "levels/L8-poison-pill/"
