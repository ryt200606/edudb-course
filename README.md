# EduDB 4.1.0 与 PostgreSQL 14.11 源码实验

[PostgreSQL 源码阅读](postgresql-reading/README.md)　·　[EduDB 内核](apps/edu-dbms/src)　·　[第 4 章性能复算](benchmark-results/README.md)　·　[报告实测版本](https://github.com/ryt200606/edudb-course/tree/24a10e47ae6579f7eb8d4092a5c6eb7a48a89cc4)

在十万行表中按主键查一条记录，为什么会有 5,113 次逻辑索引页访问？我们把规划和执行分开计数，发现查找只用了 4 次，另外 5,109 次来自规划器为取得表页数而做的全索引遍历。EduDB 4.1 改从表的描述页读取页数，同一查询的逻辑索引页访问降至 4 次。

| 想查看的内容 | 入口和预期结果 |
|---|---|
| 第 3 章，PostgreSQL 14.11 | [四项实验](postgresql-reading/experiments/README.md)涵盖统计估计、覆盖索引、事务等待和崩溃恢复。可先用[临时表 SQL](postgresql-reading/experiments/mechanisms.sql)观察目标页修改前后的回表次数。 |
| 第 4 章，C++17 教学数据库 | [选课示例](apps/edu-dbms/demo/course-integrity.sql)在同一服务进程上验证级联删除与回滚。沿[执行入口](apps/edu-dbms/src/sql.cpp)、[完整性约束](apps/edu-dbms/src/sql_integrity.inc)和[页存储](apps/edu-dbms/src/storage.cpp)阅读。 |
| 第 4 章，性能表格 | [数值样本及说明](benchmark-results/README.md)可离线复算两平台对照。十万行、8 个写客户端时，启用组提交后，WSL2 吞吐从每秒 214.13 笔升至 288.47 笔，Windows 则从 49.86 笔降至 23.80 笔。 |
| 教材第 10–16 章 | [逐章 SQL](apps/edu-dbms/docs/ch10-16/examples)、[章节与源码对应表](apps/edu-dbms/docs/ch10-16/coverage-4.1.json)以及[分项测试结果](apps/edu-dbms/docs/ch10-16/release-4.1-validation.json)。 |

从仓库根目录执行以下命令即可复算报告中的五张性能表。只需要 Python 3.8 或更高版本和仓库里的两个 CSV 文件。Windows 可使用 `py -3` 代替 `python3`。

```sh
python3 benchmark-results/recompute.py
```

脚本检查 3,636 条样本和 15,120 笔事务的提交延迟，再按最近秩计算 P95。页访问统计反映引擎执行的逻辑操作。两平台同处一台笔记本，测量期间有供电切换，比较时应保留平台与负载条件。

## 启动与选课演示

准备 CMake 3.16 或更高版本、支持 C++17 的编译器和 Ninja。HTTP 与 JSON 库已随源码提供，版本和许可证见 [third_party](apps/edu-dbms/third_party)。在 Windows 的 PowerShell 中从仓库根目录启动一个使用新数据目录的实例。

```powershell
cd apps/edu-dbms
.\build.ps1 -Test
.\start.ps1 -Port 8765 -Data .\demo-data
```

从浏览器打开 <http://127.0.0.1:8765>。在另一个终端进入同一应用目录，调用已编译的命令行程序。

```powershell
.\.build\windows\edudb.exe run --url http://127.0.0.1:8765 --file demo/course-integrity.sql
.\.build\windows\edudb.exe shell --url http://127.0.0.1:8765
```

随附的 12 条 SQL 在新库中建立学生、课程和选课表。删除一名学生后，事务内只剩一条选课记录。执行 `ROLLBACK` 后，两条记录都能再次读到，其中一条成绩为 `NULL`。重复演示请另选新目录。

Linux 用户从仓库根目录运行以下命令构建相同内核并执行原生测试。启动后可在另一终端将上面的程序路径改为 `.build/linux/edudb`。

```sh
cd apps/edu-dbms
bash build.sh
.build/linux/edudb serve --data ./demo-data --web ./web --port 8765
```

本版控制格式为 4、物理页格式为 3。4.1 新库的最低读取器为 5。升级已有 4.0 库时，先关停旧库，再用 `edudb migrate-v4 --source 旧目录 --data 新目录` 生成独立副本。

## 从 SQL 追到内核

| 课堂问题 | 可复核的入口 | 读源码时观察什么 |
|---|---|---|
| 两个会话同时删父行、插子行会怎样？ | [选课 SQL](apps/edu-dbms/demo/course-integrity.sql) · [行为与并发测试](apps/edu-dbms/tests/integrity_sql_test.cpp) | [约束执行](apps/edu-dbms/src/sql_integrity.inc)中的锁定范围、立即校验和级联删除。检查失败与显式回滚后的行集。 |
| 两列各有十个值，为什么联合等值谓词可以命中 100 行？ | [联合统计演示](apps/edu-dbms/demo/joint-statistics.sql) · [千行对照](apps/edu-dbms/tests/joint_statistics_sql_test.cpp) | [双列统计](apps/edu-dbms/src/sql_joint_statistics.inc)如何使用同一次采集的频数。比较预计输出行数、实际行数和单列索引必须访问的条目数。 |
| 四个写事务能否共享一次日志同步？ | [组提交测试](apps/edu-dbms/tests/group_commit_test.cpp) · [六个故障窗口](apps/edu-dbms/tests/commit_history.py) | [组提交](apps/edu-dbms/src/storage_group_commit.inc)保留各事务的提交记录，随后同步该批 WAL。启动参数 `--wal-group-size 1` 逐笔同步，`--wal-group-size 8 --wal-group-wait-us 500` 用于同版本对照。 |
| 主库如何移交写权？ | [Windows 与 WSL2 的交接测试](apps/edu-dbms/tests/cross_system_handoff.py) · [交接协议](apps/edu-dbms/src/fencing_handoff.inc) | 对照日志位置、移交证明和任期。旧主持久放弃写权后才签发移交证明，接管端校验目标和日志位置。这是一台宿主上的受控切换实验。 |
| 索引、外排序和覆盖访问怎样核验？ | [索引与散列回归](apps/edu-dbms/tests/sql_ch11_test.cpp) · [外排执行](apps/edu-dbms/src/storage_sort.inc) · [查询测试](apps/edu-dbms/tests) | 核对实际结果、用户堆页访问、临时段和资源上限。 |

## 测试范围与复现

[章节矩阵](apps/edu-dbms/docs/ch10-16/coverage-4.1.json)中 198 个教材条目共享部分测试。178 项有原生实现，15 项采用限定范围的替代方案，2 项为软件模型，3 项注明拒绝执行的条件。Windows 与 WSL2 发行版各通过 69 项原生测试。下列各组有自己的输入和统计单位，单独列出便于复查。

| 用例 | 数据和验证方法 |
|---|---|
| [跨接口选课](apps/edu-dbms/tests/course_integrity_interfaces.py) | [26 个步骤](apps/edu-dbms/tests/course_integrity_workload.json)覆盖复合外键、非法成绩、回滚、列变更和有序结果。命令行、HTTP 与浏览器分别验证同一输入。默认还运行 SQLite 对照，历史 PostgreSQL 14.11 对照使用另行采集的输出。 |
| [随机事务](apps/edu-dbms/tests/course_integrity_model.py) | 开发期种子 42、1729、65537 生成 240 笔事务和 519 条修改语句。按发行程序摘要另取三枚种子，每个平台得到 240 笔事务和 496 条修改语句。两组均在每笔事务结束后核对三张表，分别完成 720 次比较。 |
| [进程异常退出](apps/edu-dbms/tests/commit_history.py) | 六个中断时点分别验证已确认、已回滚和未收到确认的事务。两平台各有 36 笔已确认事务完整恢复、24 笔已回滚事务保持空集。12 笔未获确认的事务中，Windows 恢复了 9 笔，WSL2 恢复了 12 笔。 |
| Linux 调试构建 | 启用 ASan 和 UBSan 后，66 项首次通过。范围锁用例将锁等待由 5 秒调至 30 秒，完整谓词和物化改写两项将语句期限由 10 秒调至 120 秒。三项保留同一可执行文件及断言，复验通过。合计数来自分次记录。 |

上述结果对应[实测提交](https://github.com/ryt200606/edudb-course/tree/24a10e47ae6579f7eb8d4092a5c6eb7a48a89cc4)及其[验收摘要](apps/edu-dbms/docs/ch10-16/release-4.1-validation.json)。当前网页将页眉和帮助中的旧版本文字改为 4.1，内核和原生测试代码保持不变。

接管后还可验证旧主回归。Windows 原数据目录保留退役状态，在同一台 Windows 主机的新目录恢复 Linux 新主的快照，再追赶其日志。测试核对备库只读、拒绝旧令牌、两端行集指纹，以及反向交接后第 3 任期的写入。反向归档经 WSL 共享挂载转送到 Windows 本地接收器。[双向交接脚本](apps/edu-dbms/tests/cross_system_handoff.py)

从 Linux 的 `apps/edu-dbms` 目录执行以下独立实验，各自使用新的输出路径。所有 Python 校验均应保留断言。故障脚本只对自身创建的临时服务进行进程中断测试。

```sh
python3 tests/course_integrity_model.py --exe .build/linux/edudb --web ./web --output ./model-run
python3 tests/course_integrity_model.py --exe .build/linux/edudb --web ./web --output ./held-out-run --seeds 2329204699 3474373590 3062379017
python3 tests/commit_history.py --exe .build/linux/edudb --output ./history-run
python3 tests/optimizer_lifecycle.py --exe .build/linux/edudb --web ./web --output ./mcv-lifecycle.json
python3 tests/kernel_benchmark.py --exe .build/linux/edudb --label candidate --profile smoke --output ./bench-smoke
```

复现 26 步接口用例还需 Python 3.11 或更高版本、Node.js、可由 `require('playwright')` 加载的 Playwright 包和 Chromium。先在该目录准备依赖，再执行以下命令。

```sh
python3 tests/course_integrity_interfaces.py --exe .build/linux/edudb --web ./web --output ./interface-run
```

### 重新计时

[矩阵驱动](apps/edu-dbms/tests/kernel_benchmark_matrix.py)在同一平台依次运行对照程序、新版组提交和新版逐笔同步，保留每次样本、配置、程序摘要与行集指纹。重开数据库进程会清空引擎缓冲，宿主文件缓存仍可能命中。计时结果需要连同负载和缓存条件解读。

每个规模先在空库装载基础数据并保存快照。正式批量写入在已有 1 千、1 万或 10 万行的库上再导入 1,000 行，每次恢复到同一关闭快照，独立重复 7 次。每种读查询分别收集 30 次重开后和 30 次立即重读的样本。开发者可换用自己的随机种子检查约束，`tests/course_integrity_model.py --help` 给出参数；每个事务结束后分别核对三张表的有序内容。

### 分开观察查询规划与执行的页访问

一条主键点查可以只访问四个 B+ 树索引页，同时在生成计划时产生更多读操作。`read_table_for_plan` 从普通堆表的事务内描述页读取精确堆页数，再从索引根取得规划所需信息。完整结构诊断会另外遍历索引页。[表描述页与规划读取](apps/edu-dbms/src/storage.cpp) · [回归断言](apps/edu-dbms/tests/sql_test.cpp)

以下命令从 `apps/edu-dbms` 运行。第一步准备关闭的十万行数据库，第二步在它的副本上执行点查和连续二十个主键的范围查询。两条 SQL 都在自动提交、新显式事务、同一事务内重读三个条件下执行。[可重复的页访问探针](apps/edu-dbms/tests/planner_io_probe.py)

```sh
python3 tests/kernel_benchmark.py --exe .build/linux/edudb --label planner-probe --sizes 100000 --joint --prepare-only --output ./probe-fixture
python3 tests/planner_io_probe.py --exe .build/linux/edudb --web ./web --fixture ./probe-fixture/fixtures/100000 --output ./probe-result.json
```

在同一份十万行快照上，两条查询的规划索引页访问均由 5,109 次降至 0 次，执行阶段均为 4 次。点查命中 1 条覆盖记录，范围扫描命中 20 条，两者回表均为 0 次。新事务的数据文件读取从 5,119 次降至 10 次，这里计量的是操作系统文件调用。范围条件 `id>=50000 AND id<50020` 的预计结果仍约为 25,009 行，实际为 20 行，反映了同一列上下界选择率近似的误差。

也可以使用同一份基础数据观察内存与磁盘的取舍。运行下列探针，将算子内存预算从 256 KiB 改到 8 MiB。十万行表与 512 行标签表的宽字段哈希连接在两次执行中产生相同聚合结果。小预算触发一次分区，临时文件写入 19,361,868 字节；大预算在内存中完成。输出还分别记录算子估计占用峰值与操作系统报告的整个服务进程驻留峰值。[内存与临时 I/O 探针](apps/edu-dbms/tests/join_memory_probe.py)

```sh
python3 tests/join_memory_probe.py --exe .build/linux/edudb --web ./web --fixture ./probe-fixture/fixtures/100000 --output ./join-memory.json
```

### 在 Linux 重建对照版本

4.0.0 原源码依赖 Windows 系统调用。Linux 对照采用同一版本的 SQL 和 WAL 代码，只移植文件操作、文件锁、摘要及本地账户目录访问涉及的五个文件。以下命令从本仓库根目录运行，需要完整 Git 历史、Python 3、GNU patch、CMake、Ninja 和 C++17 编译器。准备器会对照实际参与实验的源树核验 116 个输入，忽略文本换行差异。[可审查的移植补丁](benchmark-control/linux-4.0.patch) · [校验清单](benchmark-control/control.json)

```sh
python3 benchmark-control/prepare.py --output /tmp/edudb-400-posix
cmake -S /tmp/edudb-400-posix -B /tmp/edudb-400-build -G Ninja \
  -DCMAKE_BUILD_TYPE=Release '-DCMAKE_CXX_FLAGS_RELEASE=-O1 -DNDEBUG'
cmake --build /tmp/edudb-400-build --target edudb --parallel 2
```

Windows 对照直接使用本仓库的 [4.0 原始源码](https://github.com/ryt200606/edudb-course/tree/66449516546f9e5e5ddcf551832f32c112e81772)。在 Linux 上，可从仓库根目录用相同编译选项构建 4.1，再把两个程序交给矩阵驱动。以下命令只执行千行小样本测试。

```sh
cmake -S apps/edu-dbms -B /tmp/edudb-410-build -G Ninja \
  -DCMAKE_BUILD_TYPE=Release '-DCMAKE_CXX_FLAGS_RELEASE=-O1 -DNDEBUG'
cmake --build /tmp/edudb-410-build --target edudb --parallel 2
python3 apps/edu-dbms/tests/kernel_benchmark_matrix.py \
  --baseline /tmp/edudb-400-build/edudb --baseline-label 4.0-posix \
  --candidate /tmp/edudb-410-build/edudb --web apps/edu-dbms/web \
  --profile smoke --sizes 1000 --output ./matrix-smoke
```

完整计时可能持续数小时。将最后一行改为 `--profile formal --sizes 1000,10000,100000 --output ./matrix-formal` 可按报告的规模和重复次数重新测量。
