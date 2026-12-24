# Wrong for L20-4: L15's alert on lag in records.
bash solutions/L20-the-raid/final/setup.sh
rsync -a --exclude setup.sh "solutions/L15-make-it-visible/messages/" "levels/L15-make-it-visible/"
