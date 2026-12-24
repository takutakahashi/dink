FROM scratch
COPY probe /probe
COPY base.txt /base.txt
ENTRYPOINT ["/probe"]
