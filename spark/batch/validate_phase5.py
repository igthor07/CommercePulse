"""Steps 147-150: independently reconcile stored Delta outputs and write report."""
from pyspark import StorageLevel
from phase5_common import *


def main():
    spark = start_spark('CommercePulse-Phase5-Validation')
    cached = []
    def disk(df):
        df = df.persist(StorageLevel.DISK_ONLY)
        cached.append(df)
        return df
    try:
        counts = {}
        for name, expected in EXPECTED.items():
            d = read(spark,SILVER,name)
            counts[name] = key_check(d,[KEYS[name]],'Silver '+name,expected)
            # Verify the exact source primary-key set, not merely row counts.
            anti(source(spark,name),d,[KEYS[name]],'raw/Silver '+name)
        o = disk(scope(read(spark,SILVER,'orders'),'order_day').select('order_id','customer_id','session_id','order_day','status','order_total','item_count'))
        d = o.filter(F.col('status')=='delivered')
        n, nd = o.count(), d.count()
        check(n==CFG['expected_scoped_orders'] and nd==CFG['expected_delivered_orders'],'Order cohort changed')
        r = read(spark,SILVER,'returns').join(o.select('order_id','status'),'order_id')
        t = read(spark,SILVER,'support_tickets').join(o.select('order_id'),'order_id')
        i = read(spark,SILVER,'order_items').join(o.select('order_id','status'),'order_id')
        s = scope(read(spark,SILVER,'sessions'),'session_day')
        gross = sum_value(d,'order_total')
        refunds = sum_value(r.filter(F.col('status')=='delivered'),'refund_amount')
        net = gross-refunds
        fact = disk(read(spark,GOLD,'order_fact'))
        key_check(fact,['order_id'],'Gold order fact',n)
        check(o.exceptAll(fact.select(*o.columns)).limit(1).count()==0,'Order fact differs from scoped order source')
        def totals(df, label, orders, delivered, g, ref):
            row = df.agg(F.sum('orders').alias('orders'),F.sum('delivered_orders').alias('delivered'),
                F.sum('gross_delivered_sales').alias('gross'),F.sum('delivered_refunds').alias('refunds'),F.sum('net_delivered_sales').alias('net')).first()
            check((row.orders,row.delivered,row.gross,row.refunds,row.net)==(orders,delivered,g,ref,g-ref),f'{label} totals mismatch: {row}')
        f = fact.agg(F.sum('gross_delivered_sales').alias('gross'),F.sum('delivered_refunds').alias('refunds'),F.sum('net_delivered_sales').alias('net')).first()
        check((f.gross,f.refunds,f.net)==(gross,refunds,net),'Fact monetary totals mismatch')
        specs = {'sales_kpis':[], 'monthly_sales':['year','month'], 'regional_sales':['region'], 'segment_sales':['segment'],
                 'order_status':['status'], 'festival_sales':['festival','festival_year','festival_date'], 'matched_ytd_sales':['year'],
                 'category_sales':['category'], 'refunds_by_reason':['status','reason'], 'support_summary':['category','status'], 'session_conversion':['device','channel']}
        gold_counts = {'order_fact':n}
        for name, keys in specs.items():
            g = read(spark,GOLD,name)
            nr = g.count()
            check(nr>0,f'Empty Gold table: {name}')
            if keys:
                check(g.select(*keys).distinct().count()==nr,f'Duplicate Gold grain: {name}')
            else:
                check(nr==1,'KPI must contain one row')
            gold_counts[name] = nr
            if name in ('sales_kpis','monthly_sales','regional_sales','segment_sales','order_status'):
                totals(g,name,n,nd,gross,refunds)
        # Festival and matched-YTD comparisons come from scoped Silver orders.
        bounds = o.agg(F.min('order_day').alias('lo'),F.max('order_day').alias('hi')).first()
        days, windows = festival_days(spark,bounds.lo,bounds.hi)
        fest = o.join(F.broadcast(days.select('order_day')),'order_day','left_semi')
        fd = fest.filter(F.col('status')=='delivered')
        fr = r.join(fd.select('order_id'),'order_id','left_semi')
        fg, fre = sum_value(fd,'order_total'),sum_value(fr,'refund_amount')
        totals(read(spark,GOLD,'festival_sales'),'festival',fest.count(),fd.count(),fg,fre)
        cutoff = min(x.last_md for x in o.groupBy(F.year('order_day')).agg(F.max(F.date_format('order_day','MM-dd')).alias('last_md')).collect())
        y = o.filter(F.date_format('order_day','MM-dd')<=cutoff)
        yd = y.filter(F.col('status')=='delivered')
        yr = r.join(yd.select('order_id'),'order_id','left_semi')
        totals(read(spark,GOLD,'matched_ytd_sales'),'matched YTD',y.count(),yd.count(),sum_value(yd,'order_total'),sum_value(yr,'refund_amount'))
        cat = read(spark,GOLD,'category_sales')
        check(sum_value(cat,'order_lines')==i.count() and sum_value(cat,'ordered_units')==sum_value(i,'quantity'),'Category lines/units mismatch')
        check(sum_value(cat,'gross_delivered_line_sales')==sum_value(i.filter(F.col('status')=='delivered'),'line_total'),'Category amount mismatch')
        rr = read(spark,GOLD,'refunds_by_reason')
        check(sum_value(rr,'return_records')==r.count() and sum_value(rr,'refund_amount')==sum_value(r,'refund_amount'),'Refund totals mismatch')
        ts = read(spark,GOLD,'support_summary')
        completed = t.filter(F.col('status').isin('closed','resolved')&(F.col('resolution_days')>=0)).count()
        check(sum_value(ts,'ticket_records')==t.count() and sum_value(ts,'completed_tickets')==completed,'Support totals mismatch')
        sc = read(spark,GOLD,'session_conversion')
        session_stats = s.agg(F.count('*').alias('n'),F.count('converted').alias('known'),count_if(F.col('converted')==True).alias('yes')).first()
        check((sum_value(sc,'sessions'),sum_value(sc,'known_flags'),sum_value(sc,'converted_sessions'))==(session_stats.n,session_stats.known,session_stats.yes),'Session conversion totals mismatch')
        lines = ['# CommercePulse — Phase 5 Relational Batch ETL','',
                 '## Actual validated results','', '| Metric | Actual |','|---|---:|',
                 f'| Source/Silver rows across seven tables | {sum(counts.values()):,} |',f'| Scoped orders | {n:,} |',f'| Delivered orders | {nd:,} |',
                 f'| Gross delivered sales | {gross:,.2f} |',f'| Refunds linked to delivered orders | {refunds:,.2f} |',f'| Net delivered sales | {net:,.2f} |',
                 f'| Observed order dates | {bounds.lo} to {bounds.hi} |',f'| Covered festival windows | {len(windows)} |',f'| Festive gross delivered sales | {fg:,.2f} |',
                 f'| Festive share of gross delivered sales | {fg/gross*100:.2f}% |',f'| Comparable YTD through | {cutoff} |',f'| Scoped return records | {r.count():,} |',f'| Scoped tickets | {t.count():,} |',f'| Completed tickets | {completed:,} |',
                 f'| Scoped sessions | {session_stats.n:,} |', '| Validation | PASS |','', '## Silver Delta tables','', '| Table | Rows |','|---|---:|']
        lines += [f'| {k} | {v:,} |' for k,v in counts.items()]
        lines += ['', '## Gold Delta tables','', '| Table | Rows |','|---|---:|']+[f'| {k} | {v:,} |' for k,v in gold_counts.items()]
        lines += ['', '## Implementation and limitations','',
                  '- Seven full-history Silver snapshots; Gold order cohort 2024–2026, child returns/tickets linked to that order cohort without filtering their own dates.',
                  '- Existing Phase 4 web-event outputs, raw datasets and Kafka checkpoints are not modified. The two synthetic datasets are never joined.',
                  '- Source counts, primary keys, selected foreign keys and order/line checks are enforced. Critical invalid data stops the job rather than silently dropping records. Optional values remain; no relational quarantine table is created.',
                  '- Currency unknown. Amounts normalized to decimal(20,2), original values retained in Silver. Order totals and line sums may differ by up to 0.01 per order. Net delivered sales are not profit or accounting revenue.',
                  '- Order-grain fact joins aggregated refunds/items/tickets before enrichment to avoid fan-out. Category sales use line totals separately.',
                  '- Session conversion uses source flags with known flags as denominator. It is not inferred from the independent web-event dataset.',
                  '- Festival dates reuse Phase 4 calendar. Only fully bounded inclusive +/-7-day windows; coverage is based on min/max order dates, not proof of complete observation or causation.',
                  '- UTC processing convention; source timezone is not established. Partial 2026 requires matched YTD comparisons.',
                  '- Local[2], 3 GB default JVM heap, disk persistence and 32 shuffle partitions; snapshots overwrite per-table transactionally, not atomically across all outputs.',
                  '- Validation covers key sets, selected source fields, relationships and aggregate reconciliations, not every derived field or every possible data quality issue.',
                  '- Git commit/push and deployment must be verified separately.','']
        REPORT.parent.mkdir(parents=True,exist_ok=True)
        tmp = REPORT.with_suffix('.tmp')
        tmp.write_text('\n'.join(lines),encoding='utf-8')
        tmp.replace(REPORT)
        print(f'ORDERS={n} DELIVERED={nd} GROSS={gross} REFUNDS={refunds} NET={net}',flush=True)
        print('Silver tables:',len(counts),'Gold tables:',len(gold_counts),flush=True)
        print('Report:',REPORT,flush=True)
        print('PHASE 5 VALIDATION PASSED',flush=True)
    finally:
        for df in reversed(cached):
            df.unpersist()
        spark.stop()

if __name__=='__main__':
    main()
