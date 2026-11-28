"""Steps 139-146: validated joins, order-grain fact and analytical Delta tables."""
from pyspark import StorageLevel
from phase5_common import *


def sales(df, *keys):
    return df.groupBy(*keys).agg(
        F.count('*').alias('orders'), count_if(F.col('status')=='delivered').alias('delivered_orders'),
        F.countDistinct('customer_id').alias('ordering_customers'),
        F.sum('gross_delivered_sales').alias('gross_delivered_sales'),
        F.sum('delivered_refunds').alias('delivered_refunds'),
        F.sum('net_delivered_sales').alias('net_delivered_sales'),
        F.round(F.avg(F.when(F.col('status')=='delivered', F.col('order_total'))),2).alias('delivered_aov'))


def main():
    spark = start_spark('CommercePulse-Phase5-Gold')
    cached = []
    def disk(df):
        df = df.persist(StorageLevel.DISK_ONLY)
        cached.append(df)
        return df
    def save(df, name):
        write(spark, df, GOLD, name)
    try:
        c,o,p,i,s,r,t = (read(spark,SILVER,n) for n in EXPECTED)
        orders = disk(scope(o,'order_day').select('order_id','customer_id','session_id','order_day','status','item_count','order_total','payment_method'))
        check(orders.count() == CFG['expected_scoped_orders'], 'Unexpected order cohort size')
        check(orders.filter(F.col('status')=='delivered').count() == CFG['expected_delivered_orders'], 'Unexpected delivered count')
        check(orders.filter(blank('customer_id')|blank('session_id')|blank('status')|F.col('order_total').isNull()|F.col('item_count').isNull()|(F.col('order_total')<=0)|(F.col('item_count')<=0)).limit(1).count()==0,'Invalid order fields')
        for a,b,k,label in [(orders,c,['customer_id'],'orders/customers'),(orders,s,['session_id'],'orders/sessions'),
                            (i,o,['order_id'],'items/orders'),(i,p,['product_id'],'items/products'),
                            (r,o,['order_id'],'returns/orders'),(r,i,['order_item_id'],'returns/items'),
                            (r,p,['product_id'],'returns/products'),(t,o,['order_id'],'tickets/orders')]:
            anti(a,b,k,label)
        # Include original date columns in Silver; chronological validation at the analytical grain.
        for df, label in [(orders.join(c.select('customer_id','signup_day'),'customer_id').filter(F.col('order_day')<F.col('signup_day')),'order before signup'),
                          (orders.join(s.select('session_id','session_day'),'session_id').filter(F.col('order_day')<F.col('session_day')),'order before session')]:
            check(df.limit(1).count()==0,label)
        # Order-level aggregation FIRST prevents fan-out when joining multiple child tables.
        items = disk(i.select('order_item_id','order_id','product_id','quantity','line_total').join(orders.select('order_id'),'order_id','left_semi'))
        check(items.filter(F.col('quantity').isNull()|(F.col('quantity')<=0)|F.col('line_total').isNull()|(F.col('line_total')<0)).limit(1).count()==0,'Invalid scoped item quantity/amount')
        item_totals = items.groupBy('order_id').agg(F.count('*').alias('line_count'), F.sum('quantity').alias('units'),F.sum('line_total').alias('line_sales'))
        check(orders.join(item_totals,'order_id','left').filter(F.col('line_count').isNull()|(F.col('line_count')!=F.col('item_count'))|(F.abs(F.col('order_total')-F.col('line_sales'))>TOL)).limit(1).count()==0,'Order/item reconciliation failed')
        ret = disk(r.select('return_id','order_id','order_item_id','product_id','return_day','reason','refund_amount').join(orders.select('order_id','order_day','status'),'order_id'))
        tickets = disk(t.select('ticket_id','order_id','created_day','category','status','resolution_days').join(orders.select('order_id','order_day'),'order_id'))
        check(ret.filter(F.col('refund_amount').isNull()|(F.col('refund_amount')<0)|(F.col('return_day')<F.col('order_day'))).limit(1).count()==0,'Invalid scoped refund or return date')
        check(tickets.filter(F.col('created_day')<F.col('order_day')).limit(1).count()==0,'Ticket before order')
        # The return's item and order/product must refer to the same source line.
        anti(ret,i,['order_item_id','order_id','product_id'],'return line identity')
        refund_by_order = ret.groupBy('order_id').agg(F.count('*').alias('return_records'),F.sum('refund_amount').alias('all_refunds'))
        ticket_by_order = tickets.groupBy('order_id').agg(F.count('*').alias('ticket_records'))
        bounds = orders.agg(F.min('order_day').alias('lo'),F.max('order_day').alias('hi')).first()
        dates, windows = festival_days(spark,bounds.lo,bounds.hi)
        fact = (orders.join(c.select('customer_id','region','segment'),'customer_id')
            .join(s.select('session_id','device','channel'),'session_id')
            .join(item_totals,'order_id').join(refund_by_order,'order_id','left').join(ticket_by_order,'order_id','left')
            .join(F.broadcast(dates),'order_day','left')
            .fillna({'return_records':0,'ticket_records':0})
            .withColumn('all_refunds',F.coalesce('all_refunds',F.lit(ZERO)))
            .withColumn('gross_delivered_sales',F.when(F.col('status')=='delivered',F.col('order_total')).otherwise(F.lit(ZERO)))
            .withColumn('delivered_refunds',F.when(F.col('status')=='delivered',F.col('all_refunds')).otherwise(F.lit(ZERO)))
            .withColumn('net_delivered_sales',F.col('gross_delivered_sales')-F.col('delivered_refunds'))
            .withColumn('year',F.year('order_day')).withColumn('month',F.month('order_day'))
            .withColumn('period_type',F.when(F.col('festival').isNotNull(),'Festive').otherwise('Non-Festive')))
        key_check(fact,['order_id'],'order fact',CFG['expected_scoped_orders'])
        save(fact,'order_fact')
        # Reload the materialized fact instead of re-running the large join for each KPI.
        fact = disk(read(spark,GOLD,'order_fact'))
        save(sales(fact),'sales_kpis')
        save(sales(fact,'year','month'),'monthly_sales')
        save(sales(fact,'region'),'regional_sales')
        save(sales(fact,'segment'),'segment_sales')
        save(sales(fact,'status'),'order_status')
        save(sales(fact.filter(F.col('festival').isNotNull()),'festival','festival_year','festival_date'),'festival_sales')
        # Match calendar cutoff across years to avoid comparing partial 2026 to full years.
        cutoff = min(row['last_md'] for row in fact.groupBy('year').agg(F.max(F.date_format('order_day','MM-dd')).alias('last_md')).collect())
        save(sales(fact.filter(F.date_format('order_day','MM-dd')<=cutoff),'year').withColumn('through_month_day',F.lit(cutoff)),'matched_ytd_sales')
        # Product sales at line grain, no customer/ticket/refund join here.
        lines = items.join(orders.select('order_id','status'),'order_id').join(p.select('product_id','category'),'product_id')
        save(lines.groupBy('category').agg(F.count('*').alias('order_lines'),F.sum('quantity').alias('ordered_units'),
             F.sum(F.when(F.col('status')=='delivered',F.col('quantity')).otherwise(0)).alias('delivered_units'),
             F.sum(F.when(F.col('status')=='delivered',F.col('line_total')).otherwise(F.lit(ZERO))).alias('gross_delivered_line_sales')),'category_sales')
        save(ret.groupBy('status','reason').agg(F.count('*').alias('return_records'),F.sum('refund_amount').alias('refund_amount')),'refunds_by_reason')
        done = F.col('status').isin('closed','resolved') & (F.col('resolution_days')>=0)
        save(tickets.groupBy('category','status').agg(F.count('*').alias('ticket_records'),count_if(done).alias('completed_tickets'),
             F.round(F.avg(F.when(done,F.col('resolution_days'))),2).alias('avg_completed_resolution_days')),'support_summary')
        scoped_sessions = scope(s,'session_day').select('device','channel','converted')
        save(scoped_sessions.groupBy('device','channel').agg(F.count('*').alias('sessions'),F.count('converted').alias('known_flags'),
             count_if(F.col('converted')==True).alias('converted_sessions')).withColumn('conversion_rate_pct',F.when(F.col('known_flags')>0,F.round(F.col('converted_sessions')*100/F.col('known_flags'),2))),'session_conversion')
        print('RELATIONAL GOLD COMPLETED', flush=True)
    finally:
        for df in reversed(cached):
            df.unpersist()
        spark.stop()

if __name__=='__main__':
    main()
