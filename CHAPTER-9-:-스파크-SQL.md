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
Row 객체는 데이터 프레인 내부에서 레코드를 의미하고, 단순히 필드들의 고정 길이 배열이다.
getter 함수에 칼럼 번호를 넘겨 Object 타입을 받아 캐스팅에서 사용한다.

```
val topTweetText = topTweets.rdd().map(row => row.getString(0))
```

### 캐싱
* hiveCtx.cacheTable("table name")메소드라는 특수한 메소드를 써서 데이터를 메모리에 칼럼 지향 포맷으로 저장한다.
* 캐시된 테이블은 드라이버 프로그램이 실행되는 동안만 존재하므로 프로그램이 끝나면 새로 캐시해야 한다.

## 데이터 불러오고 저장하기
* 여러가지의 구조화된 데이터 소스를 기본적으로 지원하므로 특별히 복잡한 로딩 절차 없이 데이터 소스로 부터 Row 객체를 받아 올 수 있다. (하이브 테이블, JSON, 파케이 파일 등)
* 데이터 소스 API를 제공하여 에이브로, HBase, 일래스틱 서치, 카사드라 같은 것들도 연동 가능하다.
* 일반 RDD에 스키마를 붙여 데이터 프레임 변환도 가능하다.

### 아파치 하이브
* 데이터를 하이브에서 읽어 올 때 하이브가 지원하는 어떤 저장 타입이든 모두 지원한다. (텍스트 파일, RC 파일, ORC, 파케이, 에이브로, 프로토콜 버퍼 등)
* 기존 하이브에 연결하려면 hive-site.xml 파일을 스파크의 ./conf 디렉터리에 복사해서 설정을 제공한다.

### 데이터 소스 / 파케이
* 스파크 SQL은 데이터 소스 API를 제공하여 여타 다른 저장 플랫폼의 타입 체계를 데이터 모델로 자동 매핑할 수 있도록 지원한다.

### JSON
* hiveCtx에 jsonFile()을 호출하여 불러오고 printSchema()로 스키마를 출력한다.

### RDD에서 가져오기
* RDD로부터 데이터프레임을 만들어 낼 수 있다.

```
// 스칼라에서는 케이스 클래스의 RDD가 내부적으로 데이터 프레임으로 변환된다.
case class HappyPerson(handle: String, favouriteBeverate: String)

// HappyPerson을 하나 만들고 Scheme RDD로 변환한다.
val happyPeopleRDD = sc.parallelize(List(HappyPerson("holden", "coffee")))

// 내부적 변환이 발생한다. 즉, sqlCtx.createDataFrame(happyPeopleRDD)와 동일하다.
happyPeopleRDD.registerTempTable("happy_people")
```

## JDBC/ODBC 서버
* 스파크 SQL은 JDBC 기능을 제공하며 하이브의 hiveServer2와 연계된다.
* 쓰리프트 통신 프로토콜을 사용하며 JDBC 서버는 스파크가 하이브 지원을 포함해서 빌드되어야 한다.

* ODBC 드라이버는 심바에서 제작했으며 여러 스파크 벤더에서 내려받을 수 있다.

### 비라인으로 작업하기
* 비라인을 쓰면 테이블을 만들고 목록을 보고 쿼리를 날려 보는 하이브 QL 명령어들을 실행해 볼 수 있다.

### 장시간 지속 테이블과 쿼리
* JDBC 서버를 써서 여러 프로그램들 사이에서 캐시된 테이블을 공유할 수 있다.

## 사용자 정의 함수

### 스파크 SQL UDF
* 쓰고 있는 프로그래밍 언어에서 함수만 전달해서 쉽게 UDF를 등록할 수 있는 내장 메소드를 지원한다.

```
hiveCtx.udf.register("strLenScala", (_:String).length)
val tweetLength = hiveCtx.sql("SELECT strLenScala('tweet') FROM tweets LIMIT 10")
```

### 하이브 UDF
기존의 하이브 UDF를 쓸 수 있으며 표준 하이브 UDF들은 자동으로 불러와 사용할 수 있다.
직접 작성한 UDF는 UDF의 JAR파일을 애플리케이션에 포함하고 JDBC 서버를 쓴다면 그 파일들을 --jars 커맨드라인 플래그에 추가해 줄 수 있다.

HiveContext에서만 사용이 가능하다.
```
hiveCtx.sql("CREATE TEMPORARY FUNCTIO name as class.function")
```

## 스파크 SQL 성능
* 데이터를 캐싱할 때 메모리 기반 칼럼 지향 저장소를 쓰며 이는 더 적은 공간을 쓸 뿐만 아니라 이후의 쿼리들이 데이터의 일부만 사용한다면 데이터 읽기 연산을 최소화해준다.

### 성능 최적화 옵션
이것저것 많다.
캐싱 사이즈, 칼럼 지향 저장 포맷 자동 압술 정, 압축 코덱... 4개 밖에 없나.



