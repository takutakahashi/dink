FROM dep
COPY --from=dep /base.txt /base-from-context.txt
COPY extra.txt /extra.txt
ENTRYPOINT ["/probe"]
