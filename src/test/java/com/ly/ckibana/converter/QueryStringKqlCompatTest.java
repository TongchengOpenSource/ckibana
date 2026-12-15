/*
 * Copyright (c) 2023 LY.com All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.ly.ckibana.converter;

import com.alibaba.fastjson2.JSONObject;
import com.ly.ckibana.CommonTest;
import com.ly.ckibana.model.compute.QueryClause;
import com.ly.ckibana.model.compute.indexpattern.IndexPattern;
import com.ly.ckibana.model.enums.QueryClauseType;
import com.ly.ckibana.model.exception.UiException;
import com.ly.ckibana.model.request.CkRequestContext;
import com.ly.ckibana.strategy.clause.MatchPhraseClauseStrategy;
import com.ly.ckibana.strategy.clause.QueryStringClauseStrategy;
import org.junit.Assert;
import org.junit.Test;

import java.util.Map;

/**
 * KQL/Lucene 常用语法兼容测试：- 排除、* 和 ? 通配符.
 */
public class QueryStringKqlCompatTest extends CommonTest {

    /**
     * Lucene 查询串：- 排除、* 通配符、? 通配符、.keyword 通配符.
     */
    @Test
    public void testNegatedFieldAndWildcardInQueryString() {
        String query = buildQuery("{\"bool\":{\"must\":[{\"query_string\":{\"query\":"
                + "\"-s1:\\\"s1value\\\" AND s2:\\\"pre*\\\" AND -i1:1 AND -s3:(\\\"s3value1\\\",\\\"s3value2\\\") "
                + "AND s1.keyword:\\\"fix*\\\" AND s2:\\\"a?c\\\"\",\"analyze_wildcard\":true,\"default_field\":\"*\"}}],"
                + "\"filter\":[],\"should\":[],\"must_not\":[]}}");
        String expectedSqls = "[\"SELECT count(1) as _count FROM `table1_all` PREWHERE ( (  NOT  `s1` like '%s1value%' "
                + "AND  `s2` like 'pre%' AND NOT  `i1` = 1 AND NOT  (`s3` like '%s3value1%' OR `s3` like '%s3value2%') "
                + "AND  `s1` like 'fix%' AND  `s2` like 'a_c' ) )\"]";
        doTest("NEGATED_FIELD_AND_WILDCARD_QUERY_STRING", query, Boolean.FALSE, expectedSqls);
    }

    /**
     * KQL 字段匹配生成 match 查询.
     */
    @Test
    public void testKqlMatchQuery() {
        String query = buildQuery("{\"bool\":{\"must\":[],\"filter\":[{\"bool\":{\"should\":[{\"match\":{\"s1\":\"s1value\"}}],"
                + "\"minimum_should_match\":1}}],\"should\":[],\"must_not\":[]}}");
        String expectedSqls = "[\"SELECT count(1) as _count FROM `table1_all` PREWHERE (((`s1` like '%s1value%')))\"]";
        doTest("KQL_MATCH", query, Boolean.FALSE, expectedSqls);
    }

    /**
     * KQL 减号排除生成 must_not 单对象 + match 查询.
     */
    @Test
    public void testKqlNegatedMatchQuery() {
        String query = buildQuery("{\"bool\":{\"must\":[],\"filter\":[{\"bool\":{\"must_not\":{\"bool\":{\"should\":"
                + "[{\"match\":{\"s1\":\"s1value\"}}],\"minimum_should_match\":1}},\"must\":[],\"should\":[],\"filter\":[]}}],"
                + "\"should\":[],\"must_not\":[]}}");
        String expectedSqls = "[\"SELECT count(1) as _count FROM `table1_all` PREWHERE (( NOT ((`s1` like '%s1value%'))))\"]";
        doTest("KQL_NEGATED_MATCH", query, Boolean.FALSE, expectedSqls);
    }

    /**
     * KQL 通配符生成 query_string:{fields:[...], query:"abc*"}.
     */
    @Test
    public void testKqlWildcardQuery() {
        String query = buildQuery("{\"bool\":{\"must\":[],\"filter\":[{\"query_string\":{\"fields\":[\"s1\"],"
                + "\"query\":\"s1value*\"}}],\"should\":[],\"must_not\":[]}}");
        String expectedSqls = "[\"SELECT count(1) as _count FROM `table1_all` PREWHERE ( (  `s1` like 's1value%' ) )\"]";
        doTest("KQL_WILDCARD", query, Boolean.FALSE, expectedSqls);
    }

    @Test
    public void testPhraseRetainsLiteralCharacters() {
        Assert.assertEquals("((`s1` = '/api?a=1'))", phrase("s1.keyword", "/api?a=1"));
        Assert.assertEquals("((`s1` = '*'))", phrase("s1.keyword", "*"));
        Assert.assertEquals("(`s1` like '%a?b*%')", phrase("s1", "a?b*"));
    }

    @Test
    public void testExclusionsWithImplicitAnd() {
        Assert.assertEquals(sql("s1:ok AND -s2:bad"), sql("s1:ok -s2:bad"));
        Assert.assertEquals(sql("-s1:one AND -s2:two"), sql("-s1:one -s2:two"));
        Assert.assertEquals(sql("(s1:a OR s1:b) AND -s2:c"), sql("(s1:a OR s1:b) -s2:c"));
        Assert.assertTrue(sql("s1:ok OR -s2:bad").contains(" OR NOT "));
        Assert.assertTrue(sql("s1:ok AND (-s2:bad OR s2:x)").contains("AND ( NOT "));
    }

    @Test
    public void testExistenceByFieldType() {
        Assert.assertTrue(sql("n:*").contains("isNotNull(`n`)"));
        Assert.assertTrue(sql("-s1:*").contains("NOT  (isNotNull(`s1`) AND `s1` != '')"));
        Assert.assertTrue(sql("s1:\\*").contains("like '*'"));
    }

    @Test(expected = UiException.class)
    public void testNumericWildcardRejected() {
        sql("n:12*");
    }

    @Test
    public void testQuoteAndPatternEscaping() {
        Assert.assertTrue(sql("s1:O'Rei*").contains("like 'O\\'Rei%'"));
        Assert.assertTrue(sql("s1.keyword:O'Reilly").contains("= 'O\\'Reilly'"));
        Assert.assertTrue(sql("s1:(\"O'Rei*\",\"a_b*\")").contains("like 'O\\'Rei%' OR `s1` like 'a\\\\_b%'"));
        Assert.assertTrue(phrase("s1.keyword", "A\\B's").contains("= 'A\\\\B\\'s'"));
    }

    @Test
    public void testKqlWildcardWithSpace() {
        JSONObject params = JSONObject.parseObject("""
                {"fields":["s1"],"query":"api v*"}
                """);
        Assert.assertTrue(queryString(params).contains("`s1` like 'api v%'"));
    }

    private String sql(String query) {
        JSONObject params = new JSONObject();
        params.put("query", query);
        return queryString(params);
    }

    private String queryString(JSONObject params) {
        return new QueryStringClauseStrategy().toSql(new QueryClause(context(), params, QueryClauseType.QUERY_STRING));
    }

    private String phrase(String field, String value) {
        JSONObject params = new JSONObject();
        params.put(field, value);
        return new MatchPhraseClauseStrategy().toSql(new QueryClause(context(), params, QueryClauseType.MATCH_PHRASE));
    }

    private CkRequestContext context() {
        CkRequestContext ctx = new CkRequestContext("127.0.0.1", new IndexPattern(), 100);
        ctx.setColumns(Map.of("s1", "String", "s2", "String", "n", "Int32"));
        return ctx;
    }

    private String buildQuery(String query) {
        return "{\"aggs\":{},\"size\":0,\"_source\":{\"excludes\":[]},\"stored_fields\":[\"*\"],\"script_fields\":{},"
                + "\"docvalue_fields\":[],\"query\":" + query + ",\"timeout\":\"120000ms\"}";
    }
}
