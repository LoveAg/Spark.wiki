* DataFrame
  * RDD의 확장 모델, 관계형 DB의 테이블과 유사한 개념
  * Row 객체들의 RDD를 갖고 있으며 Row 객체는 하나의 레코드를 표현하며 스키마의 도움을 받아 기존 RDD보다 훨씬 효과적인 형태로 데이터를 저장한다.

## 스파크 SQL 라이브러리 링크
* Apache Hive (하둡 SQL 엔진)
  * 하이브 테이블이나 UDF(User Defined Function), SerDes(serialization / deserialization format), 하이브 QL(Query language) 등에 접근할 수 있다.
  * 일반적으로 위 기능들을 쓸 수 있도록 하이브 지원과 함께 스카프 SQL을 빌드하는 것이 좋다.
  * 메이븐으로 하이브 지원 가능한 스파크 SQL을 구성해 연결할 수 있다.
  ```
  <dependency>
      <groupId>org.apache.spark</groupId>
      <artifactId>spark-hive-thriftserver_${scala.compat.version}</artifactId>
      <version>1.6.0</version>
      <scope>provided</scope>
  </dependency>
  ```
  * 하이브 지원 필요성에 따라 두가지의 시작 포인트가 있다. HiveQL과 다른 하이브 기반 기능을 사용할 수 있는 HiveContext 이다.

## 애플리케이션에서 스파크 SQL 사용하기
* 스파크 SQL을 스파크 애플리케이션 내부에서 사용하기 위해서는 기존의 SparkContext를 기반으로 하는 HiveContext를 만들어야 한다. (혹은 필수 기능만 갖춘 버전인 SQLContext)
* HiveContext를 써서 구조화 데이터를 표시하는 DataFrame을 만들 수 있으며 이를 통해 SQL 작업이나 기본 RDD 연산을 수행할 수 있다.

### 스파크 SQL 초기화
```
import org.apache.spark.sql.SQLContext
import org.apache.spark.sql.hive.HiveContext

PO DECommonLib
import org.apache.spark.sql.SQLContext
import org.apache.spark.sql.hive.HiveContext
import org.apache.spark.sql.hive.thriftserver.HiveThriftServer2 

```

* 한번 HiveContext가 만들어지면 코드를 추가해서 내부 요소들을 가져올 수 있다.

```
val sc = new SparkContext(...)
val hiveCtx = new hiveContext(sc)
```

### 기본 쿼리 예제
* 테이블에 대한 쿼리를 만들려면 HiveContext나 SQLContext에서 sql()을 호출하면 된다.
```
var conf = new SparkConf(true).setAppName(getClass.getSimpleName)
conf.set("spark.serializable", "org.apache.spark.seriallzer.Kryoserlallzer")
var sc = new SparkContext(conf)
var sqlContext = new HiveContext(sc)

sqlContext.sql("SELECT * ...")
```

### 데이터 프레임
* 데이터를 읽어 들이는 것과 쿼리를 실행하는 것은 모두 결과로 데이터프레임을 되돌려 준다.
* 어떤 데이터프레임이든 임시 테이블로 등록하여 HiveContext.sql이나 SQLContext.sql로 질의를 날릴 수 있다.
* 임시 테이블 등록이나 RDD 조작없이 직접 연산을 제공하는 여러개의 트랜스포메이션을 갖고 있다.
  * show, select, filter, groupBy
* 기본 타입뿐만 아니라 구조체 혹은 그 타입들의 배열도 담을 수 있으며 타입 정의에 하이브 QL문법을 사용한다.

#### 데이터 프레임과 RDD 간의 변환

