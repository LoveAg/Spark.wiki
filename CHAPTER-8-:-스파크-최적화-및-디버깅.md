## SparkConf로 스파크 설정하기
SparkConf객체는 SparkContext를 만들기 위해 필요하다.

```
// PO DECommonLib

var conf = new SparkConf(true).setAppName(getClass.getSimpleName)
conf.set("spark.serializable", "org.apache.spark.seriallzer.Kryoserlallzer")

var sc = new SparkContext(conf)
var sqlContext = new HiveContext(sc)	
```

- set()을 호출하여 설정 값들을 추가하고 SparkContext 생성자에 넣어 주면 된다.
- spark-submit 도구를 써서 동적으로 설정 가능하며 SparkConf가 만들어질 때 감지되고 값을 채우나 텅 빈 Conf를 만들어서 SC 생성자로 넘겨주더라도 잘 쓸 수 있다.
- spark-submit은 설정 값을 파일에서 읽는 것도 지원하며 기본 마스터 설정을 같은 것들을 여러 사용자가 공유할 수 있는 환경 설정에 유용하다. 
- conf/spark-defaults.conf 파일에서 공백으로 구분된 키와 값 쌍을 찾으며 설정 파일 위치 또한 --properties-file을 써서 변경할 수 있다.

- 우선순위 : 사용자 코드에서 set()을 직접 호출 > spark-submit에 전달되는 플래그들 > 설정 파일
- 거의 모든 설정이 SparkConf 생성 시에 설정 가능하지만 **데이터를 셔플하는 데에 쓸 로컬 저장 디렉터리를 지정하기 위해서는 SPARK_LOCAL_DIRS 환경 변수를 conf/spark-env.sh 안에 쉼표로 구분된 경로들로 익스포트 해야 한다.**

## 실행을 구성하는 것: 작업, 태스크, 작업 단계
- 내부적으로 정의된 RDD 객체들의 지향성 비순환 그래프(DAG)를 갖게 되고 이것이 나중에 애션을 수행할 때 쓰이게 된다.
- 각 RDD는 자신이 어떤 타입의 관계를 갖고 있는지에 대한 메타데이터에 따라 하나 이상의 부모 RDD를 가리키는 포인터를 유지한다.

```
예제

scala> val input = sc.textFile("s3://polink-production-analytics/users/Rachel/test/input.txt")
input: org.apache.spark.rdd.RDD[String] = s3://polink-production-analytics/users/Rachel/test/input.txt MapPartitionsRDD[38] at textFile at <console>:27

scala> val tokenized = input.filter(line => line.size > 0).map(line => line.split(" "))
tokenized: org.apache.spark.rdd.RDD[Array[String]] = MapPartitionsRDD[40] at map at <console>:29

scala> val counts = tokenized.map(words => (words(0), 1)).reduceByKey{ (a, b) => a + b }
counts: org.apache.spark.rdd.RDD[(String, Int)] = ShuffledRDD[42] at reduceByKey at <console>:31

```

RDD의 가계도 출력 toDebufString() / RDD 시각화
```
scala> input.toDebugString
res1: String =
(2) s3://polink-production-analytics/users/Rachel/test/input.txt MapPartitionsRDD[38] at textFile at <console>:27 []
 |  s3://polink-production-analytics/users/Rachel/test/input.txt HadoopRDD[37] at textFile at <console>:27 []

scala> counts.toDebugString
res3: String =
(2) ShuffledRDD[42] at reduceByKey at <console>:31 []
 +-(2) MapPartitionsRDD[41] at map at <console>:31 []
    |  MapPartitionsRDD[40] at map at <console>:29 []
    |  MapPartitionsRDD[39] at filter at <console>:29 []
    |  s3://polink-production-analytics/users/Rachel/test/input.txt MapPartitionsRDD[38] at textFile at <console>:27 []
    |  s3://polink-production-analytics/users/Rachel/test/input.txt HadoopRDD[37] at textFile at <console>:27 []
```

- 스파크 스케줄러는 액션을 수행할 때 필요한 RDD 연산의 물리적 실행 계획을 만든다.
```
scala> counts.collect()
res4: Array[(String, Int)] = Array((ERROR,1), (INFO,4), (WARN,2))
```

예제 코드 액션 실행 후 HistoryServer DAG Visualization
![UI DAG Visualization](https://user-images.githubusercontent.com/27843417/33116096-c3844afe-cfa6-11e7-8c22-c217147941b8.png)

- RDD에 collect()를 호출할 때 RDD의 모든 파티션이 실체화되고 드라이버 프로그램으로 전송된다.
- 스케줄러는 연산해야 할 것을 역으로 추적하고 물리적 실행 계획을 재귀적으로 만들어 낸다.
- 각 RDD에 대해 하나의 연산 작업 단계를 출력하게 되고, 이 작업 단계는 해당 RDD의 각 파티션들을 위한 태스크들을 갖는다.
- 물리적인 작업 단계들이 연관된 RDD와 1:1로 매치되지 않을 경우 파이프라이닝을 수행하거나 여러 개의 RDD를 하나의 작업 단계로 합치는 경우에 발생할 수 있다. (동일한 들여쓰기 수준의 부모 RDD들은 물리 실행 단계에서 파이프 라이닝 된다.)
- 파이프라이닝 외에도 내부 스케줄러는 RDD가 이미 클러스터 메모리나 디스크에 캐싱되어 있는 경우 RDD 그래프의 가계도를 제거할 수도 있다.

```

캐싱된 RDD의 가계도

scala> counts.cache()
res5: counts.type = ShuffledRDD[42] at reduceByKey at <console>:31

scala> counts.toDebugString
res7: String =
(2) ShuffledRDD[42] at reduceByKey at <console>:31 [Memory Deserialized 1x Replicated]
 |       CachedPartitions: 2; MemorySize: 320.0 B; ExternalBlockStoreSize: 0.0 B; DiskSize: 0.0 B
 +-(2) MapPartitionsRDD[41] at map at <console>:31 [Memory Deserialized 1x Replicated]
    |  MapPartitionsRDD[40] at map at <console>:29 [Memory Deserialized 1x Replicated]
    |  MapPartitionsRDD[39] at filter at <console>:29 [Memory Deserialized 1x Replicated]
    |  s3://polink-production-analytics/users/Rachel/test/input.txt MapPartitionsRDD[38] at textFile at <console>:27 [Memory Deserialized 1x Replicated]
    |  s3://polink-production-analytics/users/Rachel/test/input.txt HadoopRDD[37] at textFile at <console>:27 [Memory Deserialized 1x Replicated]

```

- 특정 액션을 위해 생성되는 작업 단계(stage)들이 모여서 작업(job)을 이룬다.
- 한 번 작업 단계 그래프가 정의되면 태스크들이 만들어지고 배포 모드에 따라 내부 스케줄러로 보내진다. 물리적 작업 단계는 실행되는 데이터 파티션은 서로 다르지만 같은 일을 수행하는 태스크들을 실행 시킨다.

![job](https://user-images.githubusercontent.com/27843417/33116426-0352f1de-cfa8-11e7-9bd3-1a1be54e1aa6.png)
액션 실행 후 실행된 Job 리스트

![stage](https://user-images.githubusercontent.com/27843417/33116464-29920682-cfa8-11e7-93c8-cb067d03a852.png)
Job선택 시 보여지는 stage 리스트

![detail stage 1](https://user-images.githubusercontent.com/27843417/33116511-64f90bd0-cfa8-11e7-83a1-1e2fcb23e159.png)
![detail stage 2](https://user-images.githubusercontent.com/27843417/33116551-8cd14cda-cfa8-11e7-9e39-89ed18452dd5.png)
id 0번 stage 선택 시 출력되는 detail info

- 스파크의 실행 중 발생하는 단계들
1. 사용자 코드가 RDD의 DAG를 정의한다.
2. DAG가 액션의 실행 계획으로 변환되게 한다.
3. 태스크들이 스케줄링되고 클러스터에서 실행된다.

## 정보 찾기
세부적인 작업 진행 정보와 애플리케이션 수행에 따른 성능 통계 수치를 기록한다.

### 스파크 웹 UI
* Jobs : 진행 상황과 작업 단계, 태스크 등에 대한 수치들
주로 작업의 성능을 보기 위해 쓰인다.

* Storage : 영속화된 RDD의 정보
흠... persist 호출해도 빈화면 나오는뎅.

* Executors : 애플리케이션에 존재하는 익스큐터 목록

* Environment : 스파크 설정 디버깅

### 드라이버와 익스큐터 로그
내부적인 경고 메시지나 사용자 코드에서 발생한 예외 같은 비정상적인 이벤트에 대해 상세한 정보를 담고 있다.

로그 레벨 변경
```
cd /usr/lib/spark/conf
sudo vi log4j.properties
 
# INFO를 WARN으로 변경
log4j.rootCategory=WARN,console
```

## 성능에 관한 핵심 고려 사항

### 병렬화 수준
- 사용자 개입 없이 스파크는 RDD의 병렬화 수준이 적당한지에 대해 추론해 동작한다.
- 병렬화 개수가 너무 적으면 스파크 리소스들을 놀리게 되고 너무 많으면 각 파티션에서의 작은 오버헤드라도 누적되면서 성능 문제가 심각해질 것이다.
- 병렬화 수준 조정 방법
  1. 데이터 셔플이 필요한 연산 간에 생성되는 RDD를 위한 병렬화 정도를 인자로 줄 수 있다.
  2. 이미 존재하는 RDD를 더 적거나 더 많은 파티션을 갖도록 재배치 할 수 있다.

### 직렬화 포맷
네트워크로 데이터를 전송하거나 디스크에 쓸 때 객체들을 직렬화해 바이너리 포맷으로 변환 시켜야 하며 기본적으로 자바에 내장된 직렬화를 이용하지만 서드파티 라이브러리인 카이로도 지원한다.

### 메모리 관리
- 스파크는 각 익스큐터 내부에서 RDD 저장용(60%), 셔플 및 집합 연산 버퍼(20%), 사용자 코드(20%)를 위해 사용되며 경우에 따라 배정 비율을 조정할 수 있다.
- 스파크 기본 캐싱 동작의 요소들을 개선할 수 있다.
  * cache 연산은 MEMORY_ONLY 레벨, persist 연산은 MEMORY_AND_DISK 레벨 상황에 맞게 사용
  * MEMORY_ONLY_SEL나 MEMORY_AND_DISK_SER 저장 옵션을 써서 직렬화된 객체를 저장한다.

### 하드웨어 프로비저닝
많은 메모리와 코어가 있을수록 성능이 좋다.