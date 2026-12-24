# Wrong for L20-3: L14's tumbling windows split a cheater's burst.
bash solutions/L20-the-raid/final/setup.sh
rsync -a --exclude setup.sh "solutions/L14-strange-players/tumbling/" "levels/L14-strange-players/"
