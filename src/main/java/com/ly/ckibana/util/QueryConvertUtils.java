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
package com.ly.ckibana.util;

import java.util.Locale;

/**
 * 查询转换工具类.
 *
 * @Author: caojiaqiang
 * @createTime: 2023/9/27 5:00 PM
 * @version: 1.0
 * @Description:
 */
public class QueryConvertUtils {

    /**
     * 解析queryString语法.
     * caseIgnore，equal,like
     *
     * @param uiField     ui字段
     * @param ckFieldName ck字段名
     * @param body        转换body
     * @param type        ck字段类型
     * @return sql
     */
    public static String convertMatchPhraseToSql(String uiField, String ckFieldName, Object body, String type) {
        String value = (String) ProxyUtils.trimNull(body);
        if (ProxyUtils.isCaseIgnoreKeywordStringQuery(uiField)) {
            return SqlUtils.getEqualsSql(SqlUtils.getLowerString(ckFieldName), value.toLowerCase(Locale.ROOT), true);
        }
        if (ProxyUtils.isCaseIgnoreQuery(uiField)) {
            return SqlUtils.getCaseIgnoreString(ckFieldName, value);
        }
        if (ProxyUtils.isPreciseField(uiField)) {
            return SqlUtils.getEqualsSql(ckFieldName, value, true);
        }
        return SqlUtils.getLikeByType(ckFieldName, value, type);
    }

    /** 只有 query_string 解析通配符，match 和 match_phrase 保留原始值。 */
    public static String convertQueryStringToSql(String field, String ckName, String value, String type) {
        if (!SqlUtils.containsWildcard(value)) {
            return convertMatchPhraseToSql(field, ckName, value, type);
        }
        return ProxyUtils.isCaseIgnoreQuery(field) || ProxyUtils.isCaseIgnoreKeywordStringQuery(field)
                ? SqlUtils.getCaseIgnoreWildcardSql(ckName, value)
                : SqlUtils.getWildcardLikeSql(ckName, value);
    }
}
