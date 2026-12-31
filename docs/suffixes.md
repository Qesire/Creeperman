# 历史顶级域与公共后缀

后缀只回答这个名字是否可能是主机名。网站存在性与年份由当时的记录和原件所指的时间决定。公共后缀只用于分组，收录和去重使用完整主机与年份，EED 按竞赛规定的最右一段取权重。

## 顶级域参考表

初筛时保留规范化的完整主机，标记最右段是否见于[参考表](tlds-1996-2001.txt)。未命中只表示表里没有这一项。现行或有据可查的历史后缀都可采用。表的编制年代不限制原件的年份，不能据此剔除记录、改变年份或要求补证。

1. [IANA 根区清单](https://data.iana.org/TLD/tlds-alpha-by-domain.txt)版本 `2026123000` 含 1,435 项，取 248 个两字母项。原文件 SHA-256 为 `7dd2d88fdcfe671dd670060fe2d155d82c9b59834fdb63e37f97ad091de2e30d`。
2. 去掉 2001 年后才登记的 [tl](https://www.iana.org/whois?q=.tl)、[eu](https://www.iana.org/whois?q=.eu)、[ax](https://www.iana.org/whois?q=.ax)、[kp](https://www.iana.org/whois?q=.kp)、[rs](https://www.iana.org/whois?q=.rs)、[me](https://www.iana.org/whois?q=.me)、[sx](https://www.iana.org/whois?q=.sx)、[cw](https://www.iana.org/whois?q=.cw)、[ss](https://www.iana.org/whois?q=.ss)。
3. 补回 [zr](https://www.iana.org/domains/root/db/zr.html)、[tp](https://www.iana.org/domains/root/db/tp.html)、[yu](https://www.iana.org/domains/root/db/yu.html)、[an](https://www.iana.org/domains/root/db/an.html)、[um](https://www.iana.org/domains/root/db/um.html)，得到 **244** 个两字母项。
4. 加入 [arpa](https://www.rfc-editor.org/rfc/rfc3172.html)、[传统七项](https://www.rfc-editor.org/rfc/rfc1591.html#section-2) `com edu gov int mil net org` 及 [2001 年六项](https://www.iana.org/reports/2002/pro-report-06may02.html) `biz info name museum coop aero`。1999–2001 年参考表共 **258** 项。
5. 覆盖整个竞赛收集期时，纳入 [ISC 调查](https://downloads.isc.org/www/survey/reports/1996/07/dist-byname.html)与 [ICANN 会议记录](https://www.icann.org/en/board-activities-and-meetings/materials/transcript-part-iii-ec-pop-meeting-with-icann-board-members-25-11-1998-en)提及的 `nato`，共 **259** 项。

## 怎样拆主机

需要统计可注册域时，用 [Public Suffix List](https://publicsuffix.org/list/) 的 ICANN 段识别注册局边界。按[官方规则](https://github.com/publicsuffix/list/wiki/Format#algorithm)匹配最长后缀并处理通配和例外。可注册域（eTLD+1）取公共后缀再向左一段，其余为前缀。

| 完整主机 | 公共后缀 | 可注册域 | 前缀 |
|---|---|---|---|
| sina.com.cn | com.cn | sina.com.cn | 空 |
| www.school.bj.cn | bj.cn | school.bj.cn | www. |
| ftp.bbc.co.uk | co.uk | bbc.co.uk | ftp. |
| x.y.acme.co.jp | co.jp | acme.co.jp | x.y. |
| ohs.eunion.k12.ca.us | k12.ca.us | eunion.k12.ca.us | ohs. |

`bj.cn` 和 `k12.ca.us` 分别见[中国 1997 年域名管理办法第八条](https://www.wipo.int/wipolex/zh/text/199721)与 [RFC 1480 第 2.3 节](https://www.rfc-editor.org/rfc/rfc1480.html#section-2.3)。其他分组也需要注意规则年代。现代 PSL 只能提供当前规则下的边界推断，不能用于反推当年的登记事实。

只采用注册局规则，忽略 PRIVATE 段的平台分界。保留显式通配和例外。对没有对应规则的历史后缀，关闭 PSL 默认的隐式通配，避免把 `www.site.co.yu` 猜成注册域 `co.yu`。主机本身就是公共后缀时也没有可推得的注册域。这两种情况的注册域和前缀均为 `None`，完整主机仍在。

## 离线复核

可用带内置 PSL 数据的 [libpsl](https://github.com/rockdaboot/libpsl) 离线检查上表。比较各版本给出的分组，确认去掉 PSL 后仍能保留完整主机。无需查询 DNS 或访问这些网站。

核对时使用 libpsl 0.21.5 与 0.23.1，内置数据日期分别为 2024-01-13 和 2026-08-01（UTC）。与 [PSL 官方用例](https://raw.githubusercontent.com/publicsuffix/list/master/tests/test_psl.txt)对照时，有两类预期差异。未知的 `.example` 不推断注册域，`uk.com` 按注册局边界取 `com` 为公共后缀。两种情况均保留原主机。
