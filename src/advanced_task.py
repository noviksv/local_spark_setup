import logging

from pyspark.sql import Window
from pyspark.sql import functions as func


def get_prod_table(self, selected_nomination_info, re_run_events, handler):
    """
    get the nomination and nomination prod
    
    args:
      selected_nomination_info(spark dataframe): nomination info.
    
    returns:
      final_nomination_prod_info(spark dataframe): nominations info with TTT info.
      selected_nomination_info(spark dataframe): selected nomination with
      different report type end dates using FOP.
    """
    log = logging.getLogger(__name__)
    sqlContext = self.sqlContext if hasattr(self, 'sqlContext') else None
    if sqlContext is None:
        from pyspark.sql import SparkSession
        sqlContext = SparkSession.builder.getOrCreate()
    log.info('get_prod_table:starts')

    # getting the nomination product table and creating the final products info
    cols = [
        self.nomination_prod_table_columns['prod_level_code'],
        self.nomination_prod_table_columns['nomination_code']
    ]

    self.prod_table = (
        self.prod_table
        .where(func.trim(func.col('prod_group_status_code')) == 'Authorised')
        .where(func.trim(func.col('prod_alt_status_code')) == 'Authorised')
    )

    filtered_nomination_prod_table = (
        self.nomination_prod_table
        .where(func.col(self.nomination_prod_table_columns['fis_week_id']) == self.current_week)
        .where(func.col(self.nomination_prod_table_columns['event_type_code']).isin(['AAA']))
        .where(func.col(self.nomination_prod_table_columns['prod_level_code']).isNotNull())
    )

    # creating the product table
    nomination_prod_info = (
        filtered_nomination_prod_table
        .select(cols)
        .join(
            func.broadcast(selected_nomination_info),
            on=[self.nomination_table_columns['nomination_code']],
            how='inner'
        )
        .withColumnRenamed(
            self.nomination_prod_table_columns['prod_level_code'],
            self.prod_table_columns['prod_group_code']
        )
    )

    selected_nomination_lineitem_prod_info = (
        nomination_prod_info
        .dropDuplicates([
            self.event_table_columns['parent_event_code'],
            'line_item_id',
            self.nomination_table_columns['seg_desc_list'],
            self.prod_table_columns['prod_group_code']
        ])
    )

    prod_cols = list(self.prod_table_columns.values())
    print("-------------- product columns ---------------")
    print(prod_cols)

    tmp_prod_table = self.prod_table.select(
        "prod_group_code", "brand_name", "prod_merch_l10_code",
        "prod_merch_l10_desc", "fis_week_id",
        func.col("prod_desc").alias("prod_desc"),
        func.col("brand_name").alias("brand_desc"),
        func.col("prod_merch_l10_desc").alias("cat_desc")
    )

    selected_nomination_lineitem_prod_info = (
        tmp_prod_table
        .join(
            func.broadcast(selected_nomination_lineitem_prod_info),
            (tmp_prod_table[self.prod_table_columns['fis_week_id']] == selected_nomination_lineitem_prod_info.nomination_start_week) &
            (tmp_prod_table[self.prod_table_columns['prod_group_code']] == selected_nomination_lineitem_prod_info[self.prod_table_columns['prod_group_code']]),
            how='inner'
        )
        .withColumn('fp', func.lit('true'))
        .drop(selected_nomination_lineitem_prod_info[self.prod_table_columns['prod_group_code']])
    )

    print("--------------------- Featured Products starts ------------------")
    # getting all the featured products
    fp_prod = (
        selected_nomination_lineitem_prod_info
        .select(
            self.event_table_columns['parent_event_code'],
            'line_item_id',
            self.nomination_table_columns['seg_desc_list'],
            self.prod_table_columns['prod_group_code'],
            func.col(self.prod_table_columns['product_desc']),
            'fp',
            'nomination_start_week'
        )
        .distinct()
    )

    print("Featured Products")
    fp_prod.show(10, False)

    print("------------- Brand Products starts -------------------")
    # getting all the brands products
    brand_prod = (
        tmp_prod_table
        .join(
            func.broadcast(
                selected_nomination_lineitem_prod_info
                .select(
                    self.event_table_columns['parent_event_code'],
                    'line_item_id',
                    self.nomination_table_columns['seg_desc_list'],
                    self.prod_table_columns['prod_merch_l10_code'],
                    self.prod_table_columns['brand_name'],
                    'nomination_start_week'
                )
                .distinct()
            ),
            (tmp_prod_table[self.prod_table_columns['fis_week_id']] == selected_nomination_lineitem_prod_info.nomination_start_week) &
            (tmp_prod_table[self.prod_table_columns['brand_name']] == selected_nomination_lineitem_prod_info.brand_name) &
            (tmp_prod_table[self.prod_table_columns['prod_merch_l10_code']] == selected_nomination_lineitem_prod_info.prod_merch_l10_code),
            how='inner'
        )
        .withColumn('brand', func.lit('true'))
        .select(
            self.event_table_columns['parent_event_code'],
            'line_item_id',
            self.nomination_table_columns['seg_desc_list'],
            self.prod_table_columns['prod_group_code'],
            func.col('brand_desc'),
            'brand',
            'nomination_start_week'
        )
        .distinct()
    )

    print("Brand Products")
    brand_prod.show(10, False)

    print("------------- Category Products starts -------------------")
    # getting all the category products
    df_line_item_info = (
        selected_nomination_lineitem_prod_info
        .select(
            self.event_table_columns['parent_event_code'],
            'line_item_id',
            self.nomination_table_columns['seg_desc_list'],
            func.col(self.prod_table_columns['prod_merch_l10_code']).alias("prod_merch_l10_code"),
            func.col('nomination_start_week').alias("fis_week_id")
        )
        .distinct()
    )

    cat_prod = (
        tmp_prod_table
        .join(
            func.broadcast(df_line_item_info),
            on=['fis_week_id', 'prod_merch_l10_code'],
            how='inner'
        )
        .withColumn('cat', func.lit('true'))
        .select(
            self.event_table_columns['parent_event_code'],
            'line_item_id',
            self.nomination_table_columns['seg_desc_list'],
            self.prod_table_columns['prod_group_code'],
            "cat_desc",
            'cat',
            func.col("fis_week_id").alias('nomination_start_week')
        )
        .distinct()
    )

    print("Category Products")
    cat_prod.show(10, False)

    # joining all the prod tables
    fp_brand_prod = (
        fp_prod
        .join(
            func.broadcast(brand_prod),
            on=[
                self.event_table_columns['parent_event_code'],
                'line_item_id',
                self.nomination_table_columns['seg_desc_list'],
                self.prod_table_columns['prod_group_code'],
                'nomination_start_week'
            ],
            how='outer'
        )
    )

    final_nomination_prod_info = (
        func.broadcast(fp_brand_prod)
        .join(
            cat_prod,
            on=[
                self.event_table_columns['parent_event_code'],
                'line_item_id',
                self.nomination_table_columns['seg_desc_list'],
                self.prod_table_columns['prod_group_code'],
                'nomination_start_week'
            ],
            how='outer'
        )
    )

    # writing the table
    sqlContext.sql('drop table if exists ' + self.dynamic_tables['final_nomination_prod_info'])
    final_nomination_prod_info.write.saveAsTable(self.dynamic_tables['final_nomination_prod_info'])
    final_nomination_prod_info = sqlContext.table(self.dynamic_tables['final_nomination_prod_info'])

    brand_cat_info = (
        nomination_prod_info
        .select(
            self.event_table_columns['parent_event_code'],
            self.prod_table_columns['prod_group_code'],
            'event_start_week'
        )
        .dropDuplicates()
        .join(
            self.prod_table.select(prod_cols),
            (self.prod_table[self.prod_table_columns['fis_week_id']] == nomination_prod_info.event_start_week) &
            (self.prod_table[self.prod_table_columns['prod_group_code']] == nomination_prod_info[self.prod_table_columns['prod_group_code']]),
            how='inner'
        )
        .select(
            self.event_table_columns['parent_event_code'],
            self.prod_table_columns['brand_name'],
            self.prod_table_columns['prod_merch_l10_code'],
            self.prod_table_columns['prod_merch_l10_desc']
        )
        .distinct()
    )

    # getting the mode of the L10 codes
    win_mode = (
        Window
        .partitionBy(self.event_table_columns['parent_event_code'])
        .orderBy(func.desc('l10_count'))
    )

    brand_cat_info = (
        brand_cat_info
        .groupBy(
            self.event_table_columns['parent_event_code'],
            self.prod_table_columns['brand_name']
        )
        .agg(func.count(self.prod_table_columns['brand_name']).alias('l10_count'))
        .withColumn('rank', func.row_number().over(win_mode))
        .where(func.col('rank') == 1)
        .drop('rank', 'l10_count')
    )

    # checking if TTT info was found in the nomination prod table or not
    prod_flag = (
        nomination_prod_info
        .select(self.event_table_columns['parent_event_code'], 'line_item_id')
        .distinct()
        .withColumn('prod_found_flag', func.lit(1))
    )

    print('count of brand_cat : ' + str(brand_cat_info.count()))

    # getting the selected campaigns and brand name
    selected_nomination_info = (
        selected_nomination_info
        .join(
            func.broadcast(brand_cat_info),
            on=[self.event_table_columns['parent_event_code']],
            how='left'
        )
        .join(
            func.broadcast(prod_flag),
            on=[
                self.event_table_columns['parent_event_code'],
                'line_item_id'
            ],
            how='left'
        )
        .fillna({'prod_found_flag': 0})
    )

    print('before FOP count ' + str(selected_nomination_info.count()))

    # getting the FOP information
    selected_nomination_info = self.get_fop_windows(selected_nomination_info)
    print("after fop caculation")
    selected_nomination_info.show(20, False)

    if (self.re_run == 'true') and (int(self.current_date.weekday()) == int(self.re_run_day)):
        selected_nomination_info = (
            selected_nomination_info
            .join(
                func.broadcast(
                    re_run_events
                    .select(
                        self.event_table_columns['parent_event_code'],
                        're_run'
                    )
                    .distinct()
                ),
                on=self.event_table_columns['parent_event_code'],
                how='left'
            )
        )

        # setting the eligble re-run report type using the end dates
        selected_nomination_info = (
            selected_nomination_info
            .withColumn(
                'rerun_type',
                func.when(
                    (func.col('re_run') == 1) &
                    (func.col('post_event_end_date_2') <= self.previous_date),
                    func.lit('post2')
                )
                .when(
                    (func.col('re_run') == 1) &
                    (func.col('post_event_end_date') <= self.previous_date) &
                    (func.col('post_event_end_date_2') > self.previous_date),
                    func.lit('post')
                )
                .when(
                    (func.col('re_run') == 1) &
                    ((func.col('event_end_date') < self.previous_date) &
                     (func.col('rolling_event_end_date') > self.previous_date)),
                    func.lit('eoc')
                )
                .when(
                    (func.col('re_run') == 1) &
                    ((func.col('rolling_event_end_date') < self.previous_date) &
                     (func.col('post_event_end_date') > self.previous_date)),
                    func.lit('rolling')
                )
            )
        )

        # removing post 2 re runs
        selected_nomination_info = (
            selected_nomination_info
            .withColumn(
                'rerun_type',
                func.when(
                    func.col('rerun_type') == 'post2',
                    func.lit(None)
                )
                .otherwise(func.col('rerun_type'))
            )
        )
    else:
        selected_nomination_info = (
            selected_nomination_info
            .withColumn('rerun_type', func.lit(None).cast('string'))
        )

    selected_nomination_info = (
        selected_nomination_info
        .withColumn(
            'report_type',
            func.when(
                ((func.col('event_end_date') == self.previous_date) |
                 (func.col('rerun_type') == 'eoc')),
                func.lit('eoc')
            )
            .when(
                (func.col('rolling_event_end_date') == self.previous_date) &
                (func.col('rerun_type') == 'rolling'),
                func.lit('rolling_rerun')
            )
            .when(
                (func.col('rolling_event_end_date') != self.previous_date) &
                (func.col('rerun_type') == 'rolling'),
                func.lit('rolling_rerun')
            )
            .when(
                (func.col('rolling_event_end_date') == self.previous_date) &
                (func.col('rerun_type').isNull()),
                func.lit('rolling')
            )
            .when(
                (func.col('post_event_end_date') == self.previous_date) &
                (func.col('rerun_type') == 'post'),
                func.lit('post_rerun')
            )
            .when(
                (func.col('post_event_end_date') != self.previous_date) &
                (func.col('rerun_type') == 'post'),
                func.lit('post_rerun')
            )
            .when(
                (func.col('post_event_end_date') == self.previous_date) &
                (func.col('rerun_type').isNull()),
                func.lit('post')
            )
            .when(
                (func.col('post_event_end_date_2') == self.previous_date) &
                (func.col('rerun_type') == 'post2'),
                func.lit('post_rerun2')
            )
            .when(
                (func.col('post_event_end_date_2') != self.previous_date) &
                (func.col('rerun_type') == 'post2'),
                func.lit('post_rerun2')
            )
            .when(
                (func.col('post_event_end_date_2') == self.previous_date) &
                (func.col('rerun_type').isNull()),
                func.lit('post2')
            )
        )
    )

    # writing interim nomination table
    sqlContext.sql('drop table if exists ' + self.dynamic_tables['interim_nominations_table'])
    selected_nomination_info.write.saveAsTable(self.dynamic_tables['interim_nominations_table'])
    selected_nomination_info = sqlContext.table(self.dynamic_tables['interim_nominations_table'])

    # job monitor status update for the eoc scheduled campaigns
    handler.job_monitor_handler('eoc', 'scheduled', selected_nomination_info)

    # job monitor status update for the rolling scheduled campaigns
    handler.job_monitor_handler('rolling', 'scheduled', selected_nomination_info)

    # job monitor status update for the post scheduled campaigns
    handler.job_monitor_handler('post', 'scheduled', selected_nomination_info)

    # job monitor status update for the post scheduled campaigns
    handler.job_monitor_handler('post2', 'scheduled', selected_nomination_info)

    # checking campaigns with missing products
    missing_products_camps = (
        selected_nomination_info
        .where(func.col('report_type').isNotNull())
        .groupBy(
            self.event_table_columns['parent_event_code'],
            self.event_table_columns['event_desc'],
            'report_type'
        )
        .agg(func.min(func.col('prod_found_flag')).alias('prod_found_flag'))
        .where(func.col('prod_found_flag') == 0)
    )

    # job monitor status update for the missing prod campaigns
    handler.job_monitor_handler('', 'missing_prod', missing_products_camps)

    log.info('missing products campaigns')

    # checking campaigns with invalid products
    missing_products = missing_products_camps.toPandas().parent_event_code.tolist()
    
    # selecting the campaigns where products are found
    selected_nomination_info = (
        selected_nomination_info
        .where(
            (func.col('report_type').isNotNull()) &
            ~(func.col(self.event_table_columns['parent_event_code']).isin(missing_products))
        )
    )

    # getting invalid products info
    selected_nomination_info = self.get_invalid_prod_camps(
        final_nomination_prod_info,
        selected_nomination_info,
        handler
    )

    # checking transaction data
    selected_nomination_info = self.check_trans_data(selected_nomination_info)

    # getting rate card info
    selected_nomination_info = self.get_rate_card(selected_nomination_info)

    # writing nomination table
    sqlContext.sql('drop table if exists ' + self.dynamic_tables['final_nominations_table'])
    selected_nomination_info.write.saveAsTable(self.dynamic_tables['final_nominations_table'])
    selected_nomination_info = sqlContext.table(self.dynamic_tables['final_nominations_table'])

    # getting the nomination info at the lineitem level.
    selected_nomination_lineitem_info = (
        selected_nomination_info
        .dropDuplicates([
            self.event_table_columns['parent_event_code'],
            'line_item_id',
            self.nomination_table_columns['seg_desc_list']
        ])
    )

    # joining with the nomination info table
    final_nomination_prod_info = (
        final_nomination_prod_info
        .drop('nomination_start_week')
        .join(
            selected_nomination_lineitem_info,
            on=[
                self.event_table_columns['parent_event_code'],
                'line_item_id',
                self.nomination_table_columns['seg_desc_list']
            ],
            how='inner'
        )
    )

    log.info('get_prod_table:ends')

    return final_nomination_prod_info, selected_nomination_info
